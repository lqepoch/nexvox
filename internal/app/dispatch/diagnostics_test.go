package dispatch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

func TestDispatchDiagnosticsHighAndFullWithRealMemoryLeases(t *testing.T) {
	for _, level := range []logging.Level{logging.High, logging.Full} {
		for _, attempts := range []int{1, 2} {
			name := level.String() + map[int]string{1: "/exhausted", 2: "/pending"}[attempts]
			t.Run(name, func(t *testing.T) {
				store, route, cfg, _ := fixture(t, 2, attempts)
				const sentinel = "private diagnostic sentinel"
				first := appendMessage(t, store, route, "private-message-1", sentinel)
				second := appendMessage(t, store, route, "private-message-2", sentinel)
				var out bytes.Buffer
				logger, err := logging.New(logging.Config{Level: level}, &out)
				if err != nil {
					t.Fatal(err)
				}
				pump, err := logging.NewPump(logger, 4)
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				t.Cleanup(func() { _ = pump.Shutdown(context.Background()) })
				cfg.Diagnostics = pump
				d := mustNew(t, store.DispatchOutbox(), publishFunc(func(context.Context, channel.WorldChannelKey, []byte) error {
					return errors.New(sentinel)
				}), cfg)
				stats, err := d.RunOnce(ctx)
				if !errors.Is(err, ErrPublish) || stats != (Stats{Claimed: 2, RetryRecorded: 2}) {
					t.Fatalf("unexpected dispatch: %+v %v", stats, err)
				}
				wantState := memory.Pending
				if attempts == 1 {
					wantState = memory.Exhausted
				}
				assertState(t, store, route, first, wantState)
				assertState(t, store, route, second, wantState)
				if stats, err := d.RunOnce(ctx); err != nil || stats != (Stats{}) {
					t.Fatalf("idle poll: %+v %v", stats, err)
				}
				if err := pump.Shutdown(ctx); err != nil {
					t.Fatal(err)
				}
				if strings.Contains(out.String(), sentinel) || strings.Contains(out.String(), "private-message") {
					t.Fatal("private fixture escaped into logs")
				}
				var got []string
				for line := range strings.Lines(out.String()) {
					var record struct {
						Event     string
						Severity  string
						Component string
					}
					if err := json.Unmarshal([]byte(line), &record); err != nil || record.Component != "message" {
						t.Fatalf("invalid typed output: %q", line)
					}
					got = append(got, record.Event+":"+record.Severity)
				}
				want := []string{"dispatch_retry_disposition_recorded:info"}
				if level == logging.Full {
					want = append([]string{"dispatch_claim_observed:debug"}, want...)
				}
				if !slices.Equal(got, want) {
					t.Fatalf("events %v want %v", got, want)
				}
			})
		}
	}
}

type dispatchDiagnosticsSpy struct{ events []logging.Event }

func (s *dispatchDiagnosticsSpy) TryLog(e logging.Event) { s.events = append(s.events, e) }

func TestLateOrFailedRetryDoesNotReportDisposition(t *testing.T) {
	for _, late := range []bool{false, true} {
		name := map[bool]string{true: "late", false: "failed"}[late]
		t.Run(name, func(t *testing.T) {
			store, route, cfg, _ := fixture(t, 1, 2)
			id := appendMessage(t, store, route, "private-id", "synthetic")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			spy := &dispatchDiagnosticsSpy{}
			cfg.Diagnostics = spy
			backend := fakeOutbox{Repository: store, retry: func(ctx context.Context, c memory.Claim, delay time.Duration) error {
				if !late {
					return errors.New("not written")
				}
				err := store.Retry(ctx, c, delay)
				cancel()
				return err
			}}
			d := mustNew(t, backend, publishFunc(func(context.Context, channel.WorldChannelKey, []byte) error {
				return ErrPublish
			}), cfg)
			stats, err := d.RunOnce(ctx)
			if late {
				if !errors.Is(err, context.Canceled) || stats.RetryRecorded != 1 {
					t.Fatalf("late retry changed result: %+v %v", stats, err)
				}
				assertState(t, store, route, id, memory.Pending)
			} else {
				if !errors.Is(err, ErrSettle) || stats.RetryRecorded != 0 {
					t.Fatalf("failed retry changed result: %+v %v", stats, err)
				}
				assertState(t, store, route, id, memory.Leased)
			}
			want := []logging.Event{{Module: logging.Message, Code: logging.DispatchClaimObserved}}
			if !slices.Equal(spy.events, want) {
				t.Fatalf("unconfirmed disposition emitted: %+v", spy.events)
			}
		})
	}
}
