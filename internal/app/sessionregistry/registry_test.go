package sessionregistry

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/session"
)

type generationFunc func(context.Context, Principal) (session.Generation, error)

func (f generationFunc) CurrentGeneration(ctx context.Context, p Principal) (session.Generation, error) {
	return f(ctx, p)
}

type fixtureClock struct {
	mu    sync.Mutex
	value time.Time
}

func newClock() *fixtureClock { return &fixtureClock{value: time.Unix(1_800_000_000, 0).UTC()} }
func (c *fixtureClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.value
}
func (c *fixtureClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.value = c.value.Add(d)
}

func fixturePrincipal(t *testing.T, tenant, user string) Principal {
	t.Helper()
	tid, err := channel.ParseTenantID(tenant)
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewPrincipal(tid, user)
	if err != nil || p.Tenant() != tid || p.User() != user {
		t.Fatalf("bad fixture principal: %+v %v", p, err)
	}
	return p
}

func fixtureLifetime(t *testing.T, expiry time.Time, gen session.Generation) session.Session {
	t.Helper()
	s, err := session.New(expiry, gen)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func registryConfig(clock *fixtureClock) Config {
	return Config{GlobalLimit: 4, PerUserLimit: 2, ConcurrentNotify: 1,
		Timeout: 2 * time.Second, RetryDelay: 10 * time.Second, Now: clock.now}
}

func fixtureRegistry(t *testing.T, authority GenerationAuthority, cfg Config) *Registry {
	t.Helper()
	r, err := New(authority, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func fixtureRegister(t *testing.T, r *Registry, p Principal, id string, s session.Session, notify Notify) *Registration {
	t.Helper()
	h, err := r.Register(t.Context(), p, id, s, notify)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Release)
	return h
}

func TestRegistryScopeStrictCapacityAndRelease(t *testing.T) {
	clock := newClock()
	cfg := registryConfig(clock)
	cfg.GlobalLimit, cfg.PerUserLimit = 2, 1
	a := fixturePrincipal(t, "tenant-a", "same-user")
	b := fixturePrincipal(t, "tenant-b", "same-user")
	c := fixturePrincipal(t, "tenant-a", "other-user")
	authority := generationFunc(func(context.Context, Principal) (session.Generation, error) { return 1, nil })
	r := fixtureRegistry(t, authority, cfg)
	end := fixtureLifetime(t, clock.now().Add(time.Minute), 1)
	notify := Notify(func(context.Context) error { return nil })
	if got, err := r.Register(t.Context(), a, "bad/conn", end, notify); got != nil || !errors.Is(err, ErrInvalid) {
		t.Fatalf("malformed connection admitted: %v", err)
	}
	first := fixtureRegister(t, r, a, "one", end, notify)
	if _, err := r.Register(t.Context(), a, "one", end, notify); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("duplicate ID accepted: %v", err)
	}
	if _, err := r.Register(t.Context(), a, "two", end, notify); !errors.Is(err, ErrCapacity) {
		t.Fatalf("per-user cap not enforced: %v", err)
	}
	independent := fixtureRegister(t, r, b, "one", end, notify)
	if _, err := r.Register(t.Context(), c, "new", end, notify); !errors.Is(err, ErrCapacity) {
		t.Fatalf("global cap not enforced: %v", err)
	}
	if stats := r.Stats(); stats != (Stats{Occupancy: 2}) {
		t.Fatalf("rejected register changed occupancy: %+v", stats)
	}
	first.Release()
	first.Release()
	if err := first.Validate(t.Context()); !errors.Is(err, ErrInactive) {
		t.Fatalf("released handle appeared active: %v", err)
	}
	replacement := fixtureRegister(t, r, a, "one", end, notify)
	first.Release()
	if err := replacement.Validate(t.Context()); err != nil {
		t.Fatalf("old handle removed replacement: %v", err)
	}
	if err := independent.Validate(t.Context()); err != nil {
		t.Fatalf("same name in other tenant was affected: %v", err)
	}
}

func TestPendingRegistrationCannotRacePastObservedRevocation(t *testing.T) {
	clock := newClock()
	p := fixturePrincipal(t, "fixture", "actor")
	var generation atomic.Uint64
	generation.Store(1)
	var reads atomic.Int32
	onSecond, resume := make(chan struct{}), make(chan struct{})
	authority := generationFunc(func(ctx context.Context, got Principal) (session.Generation, error) {
		if got != p {
			t.Errorf("looked up alternate scope: %+v", got)
		}
		current := session.Generation(generation.Load())
		if reads.Add(1) == 2 {
			close(onSecond)
			select {
			case <-resume:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		return current, nil
	})
	r := fixtureRegistry(t, authority, registryConfig(clock))
	end := fixtureLifetime(t, clock.now().Add(time.Minute), 1)
	var notices atomic.Int32
	notify := func(context.Context) error { notices.Add(1); return nil }
	result := make(chan error, 1)
	go func() {
		h, err := r.Register(t.Context(), p, "racing", end, notify)
		if h != nil {
			h.Release()
			t.Error("racing registration escaped its fence")
		}
		result <- err
	}()
	select {
	case <-onSecond:
	case <-time.After(time.Second):
		t.Fatal("second authority read not reached")
	}
	if stats := r.Stats(); stats.Occupancy != 1 || stats.Reserved != 1 {
		t.Fatalf("reservation was not held before recheck: %+v", stats)
	}
	generation.Store(2)
	pending, err := r.Reconcile(t.Context(), p)
	if err != nil || pending.Pending != 1 || pending.Notified != 0 || notices.Load() != 0 {
		t.Fatalf("provisional socket was notified or not fenced: %+v %v", pending, err)
	}
	close(resume)
	if err := <-result; !errors.Is(err, ErrInactive) || r.Stats().Occupancy != 0 {
		t.Fatalf("stale authority reply admitted leaked reservation: %v %+v", err, r.Stats())
	}
	if _, err := r.Register(t.Context(), p, "stale", end, notify); !errors.Is(err, ErrInactive) {
		t.Fatalf("outdated token generation admitted after cleanup: %v", err)
	}
	fixtureRegister(t, r, p, "current", fixtureLifetime(t, clock.now().Add(time.Minute), 2), notify)
}

func TestReconcileDoesNotHoldLockOrClaimClosure(t *testing.T) {
	clock := newClock()
	a, b := fixturePrincipal(t, "tenant-a", "same-user"), fixturePrincipal(t, "tenant-b", "same-user")
	var aGen atomic.Uint64
	aGen.Store(1)
	r := fixtureRegistry(t, generationFunc(func(_ context.Context, p Principal) (session.Generation, error) {
		if p == a {
			return session.Generation(aGen.Load()), nil
		}
		return 1, nil
	}), registryConfig(clock))
	end := fixtureLifetime(t, clock.now().Add(time.Minute), 1)
	calls := 0
	one := fixtureRegister(t, r, a, "one", end, func(context.Context) error {
		calls++
		if stats := r.Stats(); stats.InFlight != 1 {
			t.Errorf("callback saw abandoned notification or was called without capacity: %+v", stats)
		}
		if calls == 1 {
			return errors.New("private storage detail")
		}
		return nil
	})
	other := fixtureRegister(t, r, b, "one", end, func(context.Context) error {
		t.Error("revocation notified a different tenant")
		return nil
	})
	aGen.Store(2)
	report, err := r.Reconcile(t.Context(), a)
	if !errors.Is(err, ErrUnavailable) || strings.Contains(err.Error(), "private storage detail") ||
		report != (Reconciliation{Failed: 1, Pending: 1}) {
		t.Fatalf("private callback failure not sanitized or retained: %+v %v", report, err)
	}
	if err := one.Validate(t.Context()); !errors.Is(err, ErrInactive) {
		t.Fatalf("fenced connection still validated: %v", err)
	}
	if err := other.Validate(t.Context()); err != nil {
		t.Fatalf("other tenant was fenced: %v", err)
	}
	if again, err := r.Reconcile(t.Context(), a); err != nil || again != (Reconciliation{Pending: 1}) || calls != 1 {
		t.Fatalf("retry ignored cooldown: %+v %v, calls=%d", again, err, calls)
	}
	clock.advance(r.cfg.RetryDelay)
	if retry, err := r.Reconcile(t.Context(), a); err != nil || retry != (Reconciliation{Notified: 1, Pending: 1}) || calls != 2 {
		t.Fatalf("successful notice not pending physical closure: %+v %v, calls=%d", retry, err, calls)
	}
	one.Release()
	if final, err := r.Reconcile(t.Context(), a); err != nil || final != (Reconciliation{}) {
		t.Fatalf("confirmed closure did not clear the pending notice: %+v %v", final, err)
	}
}

func TestNotificationBudgetCancellationAndReleaseStayBounded(t *testing.T) {
	clock := newClock()
	a, b := fixturePrincipal(t, "t", "a"), fixturePrincipal(t, "t", "b")
	var gen atomic.Uint64
	gen.Store(1)
	r := fixtureRegistry(t, generationFunc(func(context.Context, Principal) (session.Generation, error) {
		return session.Generation(gen.Load()), nil
	}), registryConfig(clock))
	end := fixtureLifetime(t, clock.now().Add(time.Minute), 1)
	entered, exited := make(chan struct{}), make(chan struct{})
	h := fixtureRegister(t, r, a, "first", end, func(ctx context.Context) error {
		close(entered)
		<-ctx.Done()
		close(exited)
		return ctx.Err()
	})
	otherCalls := 0
	fixtureRegister(t, r, b, "second", end, func(context.Context) error { otherCalls++; return nil })
	gen.Store(2)
	op, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		result, err := r.Reconcile(op, a)
		if result.Failed != 1 {
			t.Errorf("callback did not report cancellation: %+v", result)
		}
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("first callback did not start")
	}
	if report, err := r.Reconcile(t.Context(), b); err != nil || report != (Reconciliation{Pending: 1}) || otherCalls != 0 {
		t.Fatalf("parallel caller exceeded global notification cap: %+v %v", report, err)
	}
	h.Release()
	if stats := r.Stats(); stats.Occupancy != 2 || stats.InFlight != 1 {
		t.Fatalf("in-flight capacity freed before callback finished: %+v", stats)
	}
	cancel()
	if err := <-done; !errors.Is(err, ErrUnavailable) {
		t.Fatalf("canceled notification not surfaced: %v", err)
	}
	select {
	case <-exited:
	default:
		t.Fatal("reconcile returned before callback completed")
	}
	if stats := r.Stats(); stats.Occupancy != 1 || stats.InFlight != 0 {
		t.Fatalf("capacity retained after callback completed: %+v", stats)
	}
	if retry, err := r.Reconcile(t.Context(), b); err != nil || retry != (Reconciliation{Notified: 1, Pending: 1}) || otherCalls != 1 {
		t.Fatalf("pending second principal was lost: %+v %v", retry, err)
	}
}

func TestAuthorityOutageRollbackAndExpiryFailClosed(t *testing.T) {
	clock := newClock()
	p := fixturePrincipal(t, "tenant", "account")
	gen := session.Generation(2)
	r := fixtureRegistry(t, generationFunc(func(context.Context, Principal) (session.Generation, error) {
		if gen == 0 {
			return 0, errors.New("private authority detail")
		}
		return gen, nil
	}), registryConfig(clock))
	end := fixtureLifetime(t, clock.now().Add(time.Minute), 2)
	h := fixtureRegister(t, r, p, "fixture", end, func(context.Context) error { return nil })
	gen = 0
	if err := h.Validate(t.Context()); !errors.Is(err, ErrUnavailable) || strings.Contains(err.Error(), "private authority") {
		t.Fatalf("outage reused old authorization or exposed backend state: %v", err)
	}
	gen = 1
	if err := h.Validate(t.Context()); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("observed generation rolled backwards: %v", err)
	}
	if _, err := r.Register(t.Context(), p, "rollback", fixtureLifetime(t, clock.now().Add(time.Minute), 1), func(context.Context) error { return nil }); !errors.Is(err, ErrInactive) {
		t.Fatalf("old authority rolled current principal floor backwards: %v", err)
	}
	if _, err := r.Reconcile(t.Context(), p); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("rollback triggered incorrect notice: %v", err)
	}
	gen = 2
	clock.advance(time.Minute)
	if err := h.Validate(t.Context()); !errors.Is(err, ErrInactive) {
		t.Fatalf("expired registration validated: %v", err)
	}
	report, err := r.Reconcile(t.Context(), p)
	if err != nil || report != (Reconciliation{Notified: 1, Pending: 1}) {
		t.Fatalf("expiry did not produce a local notification: %+v %v", report, err)
	}
}

func TestInvalidRegistryConfiguration(t *testing.T) {
	clock := newClock()
	cfg := registryConfig(clock)
	cfg.ConcurrentNotify = cfg.GlobalLimit + 1
	if _, err := New(generationFunc(func(context.Context, Principal) (session.Generation, error) { return 1, nil }), cfg); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unsafe notifier limit accepted: %v", err)
	}
	if _, err := NewPrincipal(channel.TenantID{}, "account"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("missing tenant accepted: %v", err)
	}
}

func TestCanceledReservedAdmissionReleasesCapacity(t *testing.T) {
	clock := newClock()
	p := fixturePrincipal(t, "tenant", "u")
	reserved := make(chan struct{})
	var reads atomic.Int32
	r := fixtureRegistry(t, generationFunc(func(ctx context.Context, _ Principal) (session.Generation, error) {
		if reads.Add(1) == 2 {
			close(reserved)
			<-ctx.Done()
			return 0, ctx.Err()
		}
		return 1, nil
	}), registryConfig(clock))
	lifetime := fixtureLifetime(t, clock.now().Add(time.Minute), 1)
	notify := func(context.Context) error { return nil }
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		h, err := r.Register(ctx, p, "same", lifetime, notify)
		if h != nil {
			h.Release()
			t.Error("canceled Register returned an active handle")
		}
		done <- err
	}()
	select {
	case <-reserved:
	case <-time.After(time.Second):
		t.Fatal("expected a provisional registry slot")
	}
	cancel()
	if err := <-done; !errors.Is(err, ErrUnavailable) || r.Stats() != (Stats{}) {
		t.Fatalf("canceled recheck leaked a reservation: %v %+v", err, r.Stats())
	}
	fixtureRegister(t, r, p, "same", lifetime, notify)
}
