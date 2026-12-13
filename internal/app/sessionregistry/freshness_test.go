package sessionregistry

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/session"
)

func TestFreshnessLeaseCannotReviveAnExpiredIncarnation(t *testing.T) {
	wall, elapsed := newClock(), newClock()
	p := fixturePrincipal(t, "tenant", "lease-account")
	cfg := registryConfig(wall)
	cfg.FreshnessLease = 2 * time.Second
	var failure, late bool
	var closures int
	r := fixtureRegistry(t, generationFunc(func(context.Context, Principal) (session.Generation, error) {
		if late {
			elapsed.advance(2 * time.Second)
		}
		if failure {
			return 0, ErrUnavailable
		}
		return 1, nil
	}), cfg)
	r.leaseNow = elapsed.now
	lifetime := fixtureLifetime(t, wall.now().Add(time.Hour), 1)
	notify := func(context.Context) error { closures++; return nil }
	h := fixtureRegister(t, r, p, "lease-old", lifetime, notify)

	elapsed.advance(time.Second)
	if _, err := r.RecheckNext(t.Context(), 1); err != nil || !h.LocallyFresh() {
		t.Fatal("current generation did not renew the lease")
	}
	elapsed.advance(time.Second)
	failure = true
	if result, err := r.RecheckNext(t.Context(), 1); err != nil || result.Unavailable != 1 || !h.LocallyFresh() || closures != 0 {
		t.Fatal("a transient error must not renew or immediately close a still-fresh connection")
	}
	elapsed.advance(time.Second)
	if result, err := r.ExpireNext(t.Context(), 1); err != nil || result.Unavailable != 0 || result.Notified != 1 || h.LocallyFresh() || closures != 1 {
		t.Fatal("authority outage did not fence and request physical closure at the lease deadline")
	}
	if r.Stats().Occupancy != 1 {
		t.Fatal("notification released capacity before physical closure")
	}

	failure = false
	if _, err := r.RecheckNext(t.Context(), 1); err != nil || h.LocallyFresh() || !errors.Is(h.Validate(t.Context()), ErrInactive) {
		t.Fatal("restoring authority revived an expired connection")
	}
	h.Release()
	late = true
	if _, err := r.Register(t.Context(), p, "lease-late", lifetime, notify); !errors.Is(err, ErrUnavailable) || r.Stats().Occupancy != 0 {
		t.Fatal("a late authoritative response created a fresh registration")
	}
	late = false
	newConnection := fixtureRegister(t, r, p, "lease-new", lifetime, notify)
	if !newConnection.LocallyFresh() {
		t.Fatal("fresh registration was not available after recovery")
	}
}

func TestExpiryProgressWhileDifferentPrincipalAuthorityIsPending(t *testing.T) {
	wall, elapsed := newClock(), newClock()
	slow := fixturePrincipal(t, "tenant", "slow")
	other := fixturePrincipal(t, "tenant", "other")
	cfg := registryConfig(wall)
	cfg.FreshnessLease = 2 * time.Second
	var stalled bool
	entered := make(chan struct{})
	exited := make(chan struct{})
	r := fixtureRegistry(t, generationFunc(func(ctx context.Context, p Principal) (session.Generation, error) {
		if stalled && p == slow {
			close(entered)
			defer close(exited)
			<-ctx.Done()
			return 0, ctx.Err()
		}
		return 1, nil
	}), cfg)
	r.leaseNow = elapsed.now
	lifetime := fixtureLifetime(t, wall.now().Add(time.Hour), 1)
	slowConn := fixtureRegister(t, r, slow, "slow-connection", lifetime, func(context.Context) error { return nil })
	otherClosed := make(chan struct{}, 1)
	otherConn := fixtureRegister(t, r, other, "other-connection", lifetime, func(context.Context) error {
		otherClosed <- struct{}{}
		return nil
	})

	stalled = true
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = r.RecheckNext(ctx, 1)
	}()
	defer func() { cancel(); <-done }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("authority call did not enter the fixture")
	}

	elapsed.advance(cfg.FreshnessLease)
	pass, err := r.ExpireNext(t.Context(), 2)
	if err != nil || pass.Attempted != 2 || pass.Notified != 2 || otherConn.LocallyFresh() || slowConn.LocallyFresh() {
		t.Fatalf("expiry failed to progress independently: %+v, %v", pass, err)
	}
	select {
	case <-otherClosed:
	default:
		t.Fatal("the other principal did not receive the close request")
	}
	select {
	case <-exited:
		t.Fatal("the slow read already finished")
	default:
	}
}
