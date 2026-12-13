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
	if result, err := r.RecheckNext(t.Context(), 1); err != nil || result.Unavailable != 1 || result.Notified != 1 || h.LocallyFresh() || closures != 1 {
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
