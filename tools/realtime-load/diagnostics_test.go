package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/observability/logging"
)

// fixedDiagnosticsSink accepts only a bounded number of fixed-size records.
// fixedDiagnosticsSink 仅接收数量和大小均有上限的记录。
type fixedDiagnosticsSink struct {
	log   bytes.Buffer
	lines int
	limit int
}

func (s *fixedDiagnosticsSink) Write(p []byte) (int, error) {
	if s.lines == s.limit || len(p) > logging.MaxRecordBytes || bytes.Count(p, []byte{'\n'}) != 1 || p[len(p)-1] != '\n' {
		return 0, io.ErrShortWrite
	}
	s.lines++
	return s.log.Write(p)
}

func TestLoopbackSDKFanoutThroughDiagnosticLevels(t *testing.T) {
	const peers, rooms, sends = 32, 4, 8
	const wantDeliveries = sends * (peers / rooms)
	const wantOffers = 2 * peers
	for _, level := range []logging.Level{logging.Off, logging.Low, logging.Full} {
		t.Run(level.String(), func(t *testing.T) {
			sink := &fixedDiagnosticsSink{limit: wantOffers}
			logger, err := logging.New(logging.Config{Level: level}, sink)
			if err != nil {
				t.Fatal(err)
			}
			pump, err := logging.NewPump(logger, wantOffers)
			if err != nil {
				t.Fatal(err)
			}
			stop := func() error {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				return pump.Shutdown(ctx)
			}
			t.Cleanup(func() {
				if err := stop(); err != nil {
					t.Errorf("diagnostics shutdown: %v", err)
				}
			})
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			report, err := measure(ctx, profile{
				connections: peers, rooms: rooms, rate: sends, duration: time.Second, parallel: 8,
				diagnostics: pump,
			})
			if err != nil {
				t.Fatal(err)
			}
			if report.Requested != peers || report.Established != peers || report.PeersCompleted != peers ||
				report.SuccessfulPublishes != sends || report.ExpectedDeliveries != wantDeliveries ||
				report.ObservedDeliveries != wantDeliveries || report.Warmup == nil || report.Warmup.Witnessed != peers ||
				report.Missing != 0 || report.Duplicate != 0 || report.Foreign != 0 || report.ClientErrors != 0 {
				t.Fatalf("unexpected loopback reconciliation: %+v", report)
			}
			if err := stop(); err != nil {
				t.Fatal(err)
			}
			wantStats, wantLines := logging.PumpStats{Filtered: wantOffers}, 0
			if level == logging.Full {
				wantStats, wantLines = logging.PumpStats{}, wantOffers
			}
			if got := pump.Stats(); got != wantStats || sink.lines != wantLines {
				t.Fatalf("diagnostics offers: stats=%+v lines=%d, want stats=%+v lines=%d", got, sink.lines, wantStats, wantLines)
			}
			for line := range strings.SplitSeq(strings.TrimSuffix(sink.log.String(), "\n"), "\n") {
				if line == "" {
					continue
				}
				var fields map[string]string
				if err := json.Unmarshal([]byte(line), &fields); err != nil {
					t.Fatal("invalid diagnostic record")
				}
				if _, err := time.Parse(time.RFC3339Nano, fields["time"]); err != nil {
					t.Fatal("invalid diagnostic timestamp")
				}
				delete(fields, "time")
				if !maps.Equal(fields, map[string]string{"component": "realtime", "event": "work_completed", "severity": "info"}) {
					t.Fatal("unexpected diagnostic fields")
				}
			}
		})
	}
}
