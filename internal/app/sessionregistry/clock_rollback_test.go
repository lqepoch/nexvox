package sessionregistry

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/session"
)

func TestClockRollbackCannotResurrectSessionAcrossAdmissions(t *testing.T) {
	clock := newClock()
	a := fixturePrincipal(t, "tenant", "first")
	b := fixturePrincipal(t, "tenant", "second")
	authority := generationFunc(func(context.Context, Principal) (session.Generation, error) { return 1, nil })
	r := fixtureRegistry(t, authority, registryConfig(clock))
	expiry := clock.now().Add(time.Second)
	lifetime := fixtureLifetime(t, expiry, 1)
	notify := func(context.Context) error { return nil }
	h := fixtureRegister(t, r, a, "existing", lifetime, notify)
	clock.advance(time.Second)
	// The trusted registry has observed the expiry at the exact time boundary,
	// but this other principal has not yet checked its own handle.
	// 可信注册表在确切到期边界已观察到过期，但另一主体尚未检查自身句柄。
	if _, err := r.Register(t.Context(), b, "expired", lifetime, notify); err != ErrInactive {
		t.Fatalf("expired admission: %v", err)
	}
	clock.advance(-time.Millisecond)
	if err := h.Validate(t.Context()); err != ErrUnavailable {
		t.Fatalf("rolled-back clock permitted validation: %v", err)
	}
	if _, err := r.Register(t.Context(), b, "rolled-back", lifetime, notify); err != ErrUnavailable {
		t.Fatalf("rolled-back clock permitted new admission: %v", err)
	}
	clock.advance(time.Millisecond)
	if err := h.Validate(t.Context()); err != ErrInactive {
		t.Fatalf("expired handle became active: %v", err)
	}
}

func TestClockRollbackCannotReusePositiveValidation(t *testing.T) {
	clock := newClock()
	p := fixturePrincipal(t, "tenant", "account")
	r := fixtureRegistry(t, generationFunc(func(context.Context, Principal) (session.Generation, error) { return 1, nil }), registryConfig(clock))
	h := fixtureRegister(t, r, p, "existing", fixtureLifetime(t, clock.now().Add(time.Minute), 1), func(context.Context) error { return nil })
	clock.advance(time.Second)
	if err := h.Validate(t.Context()); err != nil {
		t.Fatal(err)
	}
	clock.advance(-time.Millisecond)
	if err := h.Validate(t.Context()); err != ErrUnavailable {
		t.Fatalf("rolled-back clock was accepted: %v", err)
	}
	if _, err := r.Reconcile(t.Context(), p); err != ErrUnavailable {
		t.Fatalf("reconcile treated rolled-back clock as authoritative: %v", err)
	}
	clock.advance(time.Millisecond)
	if err := h.Validate(t.Context()); err != nil {
		t.Fatalf("healthy clock recovery failed: %v", err)
	}
}

func TestClockRollbackDoesNotUndoNewerAuthorityFence(t *testing.T) {
	clock := newClock()
	actor := fixturePrincipal(t, "tenant", "account")
	generation := session.Generation(1)
	r := fixtureRegistry(t, generationFunc(func(context.Context, Principal) (session.Generation, error) { return generation, nil }), registryConfig(clock))
	h := fixtureRegister(t, r, actor, "owned", fixtureLifetime(t, clock.now().Add(time.Minute), 1), func(context.Context) error { return nil })
	clock.advance(-time.Second)
	generation = 2
	if _, err := r.Reconcile(t.Context(), actor); err != ErrUnavailable {
		t.Fatalf("rollback reconcile: %v", err)
	}
	clock.advance(time.Second)
	if stats := r.Stats(); stats.Fenced != 1 {
		t.Fatalf("newer accepted generation did not fence during wall-clock rollback: %+v", stats)
	}
	if err := h.Validate(t.Context()); err != ErrInactive {
		t.Fatalf("restoring time reopened fenced registration: %v", err)
	}
}

func TestFailedFinalAuthorityReadStillRecordsObservedExpiry(t *testing.T) {
	clock := newClock()
	a := fixturePrincipal(t, "tenant", "owner")
	b := fixturePrincipal(t, "tenant", "other")
	calls := 0
	r := fixtureRegistry(t, generationFunc(func(_ context.Context, p Principal) (session.Generation, error) {
		if p == b {
			calls++
			if calls == 2 {
				clock.advance(time.Second)
				return 0, errors.New("synthetic authority unavailable")
			}
		}
		return 1, nil
	}), registryConfig(clock))
	life := fixtureLifetime(t, clock.now().Add(time.Second), 1)
	notify := func(context.Context) error { return nil }
	h := fixtureRegister(t, r, a, "owned", life, notify)
	if _, err := r.Register(t.Context(), b, "check", life, notify); err != ErrUnavailable {
		t.Fatalf("final authority failure was not rejected: %v", err)
	}
	clock.advance(-time.Millisecond)
	if err := h.Validate(t.Context()); err != ErrUnavailable {
		t.Fatalf("failed final admission discarded trusted expiry sample: %v", err)
	}
}

func TestBlockedClockDoesNotHoldRegistryLockOrCommitOlderSample(t *testing.T) {
	clock := newClock()
	p := fixturePrincipal(t, "tenant", "account")
	cfg := registryConfig(clock)
	var block atomic.Bool
	entered, unblock := make(chan struct{}), make(chan struct{})
	unblocked := false
	cfg.Now = func() time.Time {
		sample := clock.now()
		if block.Swap(false) {
			close(entered)
			<-unblock
		}
		return sample
	}
	r := fixtureRegistry(t, generationFunc(func(context.Context, Principal) (session.Generation, error) { return 1, nil }), cfg)
	lifetime := fixtureLifetime(t, clock.now().Add(time.Second), 1)
	notify := func(context.Context) error { return nil }
	h := fixtureRegister(t, r, p, "owned", lifetime, notify)
	spare := fixtureRegister(t, r, p, "spare", lifetime, notify)
	block.Store(true)
	validated := make(chan error, 1)
	go func() { validated <- h.Validate(t.Context()) }()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("clock sampling did not begin")
	}
	defer func() {
		if !unblocked {
			close(unblock)
		}
	}()
	progress := make(chan Stats, 1)
	go func() { spare.Release(); progress <- r.Stats() }()
	select {
	case stats := <-progress:
		if stats.Occupancy != 1 {
			t.Fatalf("release did not finish: %+v", stats)
		}
	case <-ctx.Done():
		t.Fatal("blocked clock prevented unrelated release/stats")
	}
	clock.advance(time.Second)
	// A new sample at expiry must commit while the older validation is stalled.
	// 旧校验停滞时，必须能提交达到过期边界的新采样。
	if _, err := r.Reconcile(ctx, p); err != nil {
		t.Fatalf("newer sample was blocked: %v", err)
	}
	if err := h.Validate(ctx); err != ErrInactive {
		t.Fatalf("expiry not fenced with older clock callback in flight: %v", err)
	}
	close(unblock)
	unblocked = true
	select {
	case err := <-validated:
		if err != ErrUnavailable && err != ErrInactive {
			t.Fatalf("delayed sample authorized an expired registration: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("older validation did not finish")
	}
}

func TestAlreadyCanceledOperationsNeverReadClock(t *testing.T) {
	clock := newClock()
	cfg := registryConfig(clock)
	var calls atomic.Int32
	cfg.Now = func() time.Time { calls.Add(1); return clock.now() }
	p := fixturePrincipal(t, "tenant", "account")
	r := fixtureRegistry(t, generationFunc(func(context.Context, Principal) (session.Generation, error) { return 1, nil }), cfg)
	lifetime := fixtureLifetime(t, clock.now().Add(time.Minute), 1)
	notify := func(context.Context) error { return nil }
	h := fixtureRegister(t, r, p, "owned", lifetime, notify)
	before := calls.Load()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := r.Register(ctx, p, "new", lifetime, notify); err != ErrUnavailable {
		t.Fatal(err)
	}
	if err := h.Validate(ctx); err != ErrUnavailable {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, p); err != ErrUnavailable || calls.Load() != before {
		t.Fatalf("canceled operation invoked clock: %d, %v", calls.Load()-before, err)
	}
}

func TestAcquiredExpirySampleSurvivesCancellation(t *testing.T) {
	clock := newClock()
	cfg := registryConfig(clock)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	onSample := false
	cfg.Now = func() time.Time {
		sample := clock.now()
		if onSample {
			cancel()
		}
		return sample
	}
	p := fixturePrincipal(t, "tenant", "account")
	r := fixtureRegistry(t, generationFunc(func(context.Context, Principal) (session.Generation, error) { return 1, nil }), cfg)
	h := fixtureRegister(t, r, p, "owned", fixtureLifetime(t, clock.now().Add(time.Second), 1), func(context.Context) error { return nil })
	clock.advance(time.Second)
	onSample = true
	if err := h.Validate(ctx); err != ErrUnavailable {
		t.Fatalf("canceled validation: %v", err)
	}
	onSample = false
	clock.advance(-time.Millisecond)
	if err := h.Validate(t.Context()); err != ErrUnavailable {
		t.Fatalf("canceled request discarded acquired expiry: %v", err)
	}
}
