package sessionrevocation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/domain/session"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

func checkRevocationDiagnostics(t *testing.T, level logging.Level) (Config, func(int)) {
	t.Helper()
	var sink bytes.Buffer
	logger, err := logging.New(logging.Config{Level: level}, &sink)
	if err != nil {
		t.Fatal(err)
	}
	pump, err := logging.NewPump(logger, 8)
	if err != nil {
		t.Fatal(err)
	}
	closePump := func() {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := pump.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(closePump)
	cfg := testConfig(testNow)
	cfg.Diagnostics = pump
	return cfg, func(want int) {
		t.Helper()
		closePump()
		if strings.Contains(sink.String(), "tenant") || strings.Contains(sink.String(), "same-user") || strings.Contains(sink.String(), "private-fixture") ||
			strings.Contains(sink.String(), "generation") || strings.Contains(sink.String(), "closure") {
			t.Fatal("revocation diagnostics disclosed private or unconfirmed fields")
		}
		dec := json.NewDecoder(&sink)
		dec.DisallowUnknownFields()
		got := 0
		for {
			var event struct {
				Time     time.Time `json:"time"`
				Module   string    `json:"component"`
				Severity string    `json:"severity"`
				Code     string    `json:"event"`
			}
			err := dec.Decode(&event)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil || event.Time.IsZero() || event.Module != "session" || event.Severity != "info" || event.Code != "state_transition" {
				t.Fatalf("unexpected structured diagnostic: %v", err)
			}
			got++
		}
		if got != want {
			t.Fatalf("got %d diagnostic records; want %d", got, want)
		}
	}
}

func TestRevocationDiagnosticOnlyForObservedOwnAdvance(t *testing.T) {
	for _, tc := range []struct {
		mode  string
		level logging.Level
		want  int
	}{
		{"High-pending", logging.High, 1},
		{"Off-pending", logging.Off, 0},
		{"Medium-pending", logging.Medium, 0},
		{"lost-ack", logging.Full, 0},
		{"unknown", logging.Full, 0},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			s := testStore(t)
			p := testPrincipal(t, "tenant")
			initialize(t, s, p)
			cfg, assert := checkRevocationDiagnostics(t, tc.level)
			var source Authority = s
			switch tc.mode {
			case "lost-ack", "unknown":
				source = wrappedAuthority{store: s, advance: func(c context.Context, p sessionregistry.Principal, g session.Generation) (session.Generation, error) {
					if tc.mode == "lost-ack" {
						if _, err := s.CompareAndAdvance(c, p, g); err != nil {
							return 0, err
						}
					}
					return 0, errors.New("private-fixture")
				}}
			}
			owner := testOwner(t, source, cfg)
			if tc.mode == "lost-ack" || tc.mode == "unknown" {
				res, err := owner.Revoke(t.Context(), p, 1)
				if tc.mode == "lost-ack" {
					if err != nil || res.Evidence != ObservedNewer || res.Local != LocalNoPending {
						t.Fatalf("lost response not an observer: %v", err)
					}
					requireCurrent(t, s, p, 2)
				} else if !errors.Is(err, ErrUnconfirmed) || res.Evidence != NoEvidence {
					t.Fatalf("uncertainty was treated as confirmation: %v", err)
				}
				assert(tc.want)
				return
			}
			_ = register(t, owner, p, 1, func(context.Context) error { return errors.New("private-fixture") })
			res, err := owner.Revoke(t.Context(), p, 1)
			if !errors.Is(err, ErrLocalPending) || res.Evidence != AdvancedByThisCall || res.Local != LocalUnconfirmed {
				t.Fatalf("local failure incorrectly retracted own CAS: %v", err)
			}
			retry, err := owner.Revoke(t.Context(), p, 1)
			if !errors.Is(err, ErrLocalPending) || retry.Evidence != ObservedNewer {
				t.Fatalf("retry became a second advance: %v", err)
			}
			assert(tc.want)
		})
	}
}

func TestRevocationConcurrentObserverAndOwnCASLogOnce(t *testing.T) {
	s := testStore(t)
	p := testPrincipal(t, "tenant")
	initialize(t, s, p)
	auth := &firstTwoReadBarrier{store: s, ready: make(chan struct{})}
	cfg, assert := checkRevocationDiagnostics(t, logging.Full)
	owner := testOwner(t, auth, cfg)
	var workers sync.WaitGroup
	for range 2 {
		workers.Go(func() {
			if res, err := owner.Revoke(t.Context(), p, 1); err != nil || res.Generation != 2 {
				t.Errorf("existing reconciliation failed: %v", err)
			}
		})
	}
	workers.Wait()
	assert(1)
}

func TestRevocationPanicAfterOwnCommitEscapesWithoutPositiveEvent(t *testing.T) {
	s := testStore(t)
	p := testPrincipal(t, "tenant")
	initialize(t, s, p)
	cfg, assert := checkRevocationDiagnostics(t, logging.Full)
	owner := testOwner(t, s, cfg)
	wantPanic := errors.New("private-fixture notifier failed")
	_ = register(t, owner, p, 1, func(ctx context.Context) error {
		gen, err := s.CurrentGeneration(ctx, p)
		if err != nil || gen != 2 {
			t.Fatal("reconciliation did not see real applied generation")
		}
		panic(wantPanic)
	})
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _ = owner.Revoke(t.Context(), p, 1)
	}()
	if recovered != wantPanic {
		t.Fatal("original panic identity did not pass the boundary")
	}
	requireCurrent(t, s, p, 2)
	assert(0)
}
