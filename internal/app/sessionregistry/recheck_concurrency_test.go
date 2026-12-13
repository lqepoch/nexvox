package sessionregistry

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/session"
)

func TestRecheckBoundedJoinsAndRetainsUntriedPrincipals(t *testing.T) {
	const principals = 8
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	clock := newClock()
	entered := make(chan Principal, principals)
	var enabled, hold atomic.Bool
	var active, peak atomic.Int32
	cfg := registryConfig(clock)
	cfg.GlobalLimit = principals
	r := fixtureRegistry(t, generationFunc(func(call context.Context, p Principal) (session.Generation, error) {
		if !enabled.Load() {
			return 1, nil
		}
		concurrent := active.Add(1)
		defer active.Add(-1)
		for high := peak.Load(); concurrent > high; high = peak.Load() {
			if peak.CompareAndSwap(high, concurrent) {
				break
			}
		}
		entered <- p
		if hold.Load() {
			<-call.Done()
			return 0, call.Err()
		}
		return 1, nil
	}), cfg)
	life := fixtureLifetime(t, clock.now().Add(time.Hour), 1)
	all := make([]Principal, 0, principals)
	for i := range principals {
		id := fmt.Sprintf("account-%d", i)
		p := fixturePrincipal(t, "tenant", id)
		all = append(all, p)
		fixtureRegister(t, r, p, id, life, func(context.Context) error { return nil })
	}
	type outcome struct {
		result RecheckResult
		err    error
	}
	enabled.Store(true)
	hold.Store(true)
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan outcome, 1)
	go func() {
		result, err := r.RecheckBounded(run, principals, MaxConcurrentRechecks)
		done <- outcome{result, err}
	}()
	first := make(map[Principal]bool, MaxConcurrentRechecks)
	for range MaxConcurrentRechecks {
		select {
		case p := <-entered:
			if first[p] {
				t.Fatal("one principal was processed twice in a pass")
			}
			first[p] = true
		case <-ctx.Done():
			t.Fatal("bounded authority lookups never reached the expected concurrency")
		}
	}
	if _, err := r.RecheckNext(ctx, principals); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("parallel and serial sweeps overlapped: %v", err)
	}
	if len(entered) != 0 || peak.Load() != MaxConcurrentRechecks {
		t.Fatal("refresh exceeded its concurrent-read bound")
	}
	cancel()
	select {
	case got := <-done:
		if !errors.Is(got.err, context.Canceled) || got.result.Attempted != MaxConcurrentRechecks || active.Load() != 0 {
			t.Fatalf("canceled pass scheduled extra work or left a callback running: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("canceled workers were not joined")
	}
	hold.Store(false)
	next, err := r.RecheckBounded(ctx, principals-MaxConcurrentRechecks, MaxConcurrentRechecks)
	if err != nil || next.Attempted != principals-MaxConcurrentRechecks || next.Unavailable != 0 {
		t.Fatalf("next pass did not reach the untried principals: %+v %v", next, err)
	}
	for _, p := range all {
		if !first[p] {
			select {
			case got := <-entered:
				if first[got] {
					t.Fatal("a canceled pass skipped an untried principal")
				}
			case <-ctx.Done():
				t.Fatal("an untried principal was skipped")
			}
		}
	}
	if _, err := r.RecheckBounded(ctx, principals, MaxConcurrentRechecks+1); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unbounded request was not refused: %v", err)
	}
}
