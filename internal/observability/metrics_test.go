package observability

import (
	"errors"
	"io"
	"math"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestFixedCounters(t *testing.T) {
	var r Recorder
	earlier := r.Snapshot()
	for _, event := range []Event{AdmissionMissingCredential, AdmissionDenied, AdmissionDenied, MessageAccepted} {
		if !r.Record(event) {
			t.Errorf("Record(%d) unexpectedly refused", event)
		}
	}
	s := r.Snapshot()
	for _, tc := range []struct {
		event Event
		want  uint64
		valid bool
	}{
		{0, 0, false}, {255, 0, false},
		{AdmissionMissingCredential, 1, true}, {AdmissionDenied, 2, true},
		{AdmissionUnavailable, 0, true}, {RecoveryMiss, 0, true},
		{MessageAccepted, 1, true}, {MessagePersisted, 0, true},
		{MessagePublished, 0, true}, {MessageDelivered, 0, true}, {MessageRead, 0, true},
	} {
		n, ok := s.Count(tc.event)
		if n != tc.want || ok != tc.valid {
			t.Errorf("Count(%d) = (%d, %t); want (%d, %t)", tc.event, n, ok, tc.want, tc.valid)
		}
		if !tc.valid && r.Record(tc.event) {
			t.Errorf("Record accepted undefined event %d", tc.event)
		}
	}
	if n, _ := earlier.Count(AdmissionDenied); n != 0 {
		t.Fatalf("older snapshot changed after increment: %d", n)
	}
}

func TestPrometheusText(t *testing.T) {
	var r Recorder
	r.Record(AdmissionDenied)
	r.Record(AdmissionMissingCredential)
	r.Record(MessageAccepted)
	r.Record(RecoveryMiss)
	if r.ObserveAcceptanceLatency(-time.Nanosecond) {
		t.Fatal("negative latency was recorded")
	}
	for _, elapsed := range []time.Duration{time.Millisecond, 5 * time.Millisecond, 2 * time.Second} {
		if !r.ObserveAcceptanceLatency(elapsed) {
			t.Fatal("valid latency was rejected")
		}
	}
	var got strings.Builder
	if err := r.Snapshot().WritePrometheus(&got); err != nil {
		t.Fatal(err)
	}
	const expected = `# HELP nexvox_realtime_events_total Witnessed realtime events.
# TYPE nexvox_realtime_events_total counter
nexvox_realtime_events_total{event="connection_opened"} 0
nexvox_realtime_events_total{event="connection_closed"} 0
nexvox_realtime_events_total{event="recovery_hit"} 0
nexvox_realtime_events_total{event="recovery_miss"} 1
nexvox_realtime_events_total{event="backpressure"} 0
# HELP nexvox_admission_requests_total Admission decisions by outcome.
# TYPE nexvox_admission_requests_total counter
nexvox_admission_requests_total{outcome="allowed"} 0
nexvox_admission_requests_total{outcome="missing_credential"} 1
nexvox_admission_requests_total{outcome="denied"} 1
nexvox_admission_requests_total{outcome="unavailable"} 0
nexvox_admission_requests_total{outcome="limited"} 0
# HELP nexvox_message_milestones_total Independently witnessed message milestones.
# TYPE nexvox_message_milestones_total counter
nexvox_message_milestones_total{milestone="accepted"} 1
nexvox_message_milestones_total{milestone="persisted"} 0
nexvox_message_milestones_total{milestone="published"} 0
nexvox_message_milestones_total{milestone="delivered"} 0
nexvox_message_milestones_total{milestone="read"} 0
# HELP nexvox_message_acceptance_duration_seconds Measured message acceptance latency in seconds.
# TYPE nexvox_message_acceptance_duration_seconds histogram
nexvox_message_acceptance_duration_seconds_bucket{le="0.001"} 1
nexvox_message_acceptance_duration_seconds_bucket{le="0.005"} 2
nexvox_message_acceptance_duration_seconds_bucket{le="0.01"} 2
nexvox_message_acceptance_duration_seconds_bucket{le="0.025"} 2
nexvox_message_acceptance_duration_seconds_bucket{le="0.1"} 2
nexvox_message_acceptance_duration_seconds_bucket{le="0.5"} 2
nexvox_message_acceptance_duration_seconds_bucket{le="1"} 2
nexvox_message_acceptance_duration_seconds_bucket{le="+Inf"} 3
nexvox_message_acceptance_duration_seconds_sum 2.006
nexvox_message_acceptance_duration_seconds_count 3
`
	if got.String() != expected {
		t.Errorf("unexpected exposition:\n%s", got.String())
	}
}

func TestConcurrentSnapshots(t *testing.T) {
	const workers, each = 8, 200
	var r Recorder
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range workers {
		wg.Go(func() {
			<-start
			for range each {
				r.Record(MessageAccepted)
				r.ObserveAcceptanceLatency(2 * time.Millisecond)
				r.Record(MessagePersisted)
			}
		})
	}
	close(start)
	for range each {
		// The test records these events in order, so one snapshot cannot invert them.
		// 测试按顺序记录这些事件，因此同一快照中的计数不能反转该顺序。
		s := r.Snapshot()
		accepted, _ := s.Count(MessageAccepted)
		persisted, _ := s.Count(MessagePersisted)
		if persisted > s.latency.count || s.latency.count > accepted || s.latency.buckets[1] != s.latency.count {
			t.Errorf("incoherent snapshot: accepted=%d observed=%d persisted=%d", accepted, s.latency.count, persisted)
			break
		}
	}
	wg.Wait()
	s := r.Snapshot()
	for _, event := range []Event{MessageAccepted, MessagePersisted} {
		if got, _ := s.Count(event); got != workers*each {
			t.Errorf("Count(%d) = %d; want %d", event, got, workers*each)
		}
	}
	if s.latency.count != workers*each {
		t.Fatalf("latency count = %d; want %d", s.latency.count, workers*each)
	}
}

type failingWriter struct{ err error }

func (w failingWriter) Write([]byte) (int, error) { return 0, w.err }

func TestWriterErrorsAndCounterSaturation(t *testing.T) {
	sinkErr := errors.New("sink failed")
	var r Recorder
	if err := r.Snapshot().WritePrometheus(failingWriter{sinkErr}); !errors.Is(err, sinkErr) {
		t.Errorf("WritePrometheus() = %v; want sink error", err)
	}
	if err := r.Snapshot().WritePrometheus(failingWriter{}); !errors.Is(err, io.ErrShortWrite) {
		t.Errorf("WritePrometheus() = %v; want short-write error", err)
	}
	r.s.counts[MessageRead] = math.MaxUint64
	r.s.latency.count = math.MaxUint64
	r.Record(MessageRead)
	r.ObserveAcceptanceLatency(time.Second)
	s := r.Snapshot()
	read, _ := s.Count(MessageRead)
	if read != math.MaxUint64 || s.latency.count != math.MaxUint64 {
		t.Fatal("counter wrapped past its maximum")
	}
}
