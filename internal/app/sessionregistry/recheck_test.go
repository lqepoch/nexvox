package sessionregistry

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/session"
)

func TestRecheckNextDoesNotSkipLaterAccountsOnAuthorityFailure(t *testing.T) {
	clock := newClock()
	a := fixturePrincipal(t, "tenant", "account-a")
	b := fixturePrincipal(t, "tenant", "account-b")
	c := fixturePrincipal(t, "tenant", "account-c")
	current := map[Principal]session.Generation{a: 1, b: 1, c: 1}
	var checked []Principal
	var fail bool
	r := fixtureRegistry(t, generationFunc(func(_ context.Context, p Principal) (session.Generation, error) {
		checked = append(checked, p)
		if fail && p == a {
			return 0, ErrUnavailable
		}
		return current[p], nil
	}), registryConfig(clock))
	lifetime := fixtureLifetime(t, clock.now().Add(time.Hour), 1)
	var aCloses, cCloses int
	fixtureRegister(t, r, a, "a-1", lifetime, func(context.Context) error { aCloses++; return nil })
	b1 := fixtureRegister(t, r, b, "b-1", lifetime, func(context.Context) error { t.Error("unaffected b notified"); return nil })
	b2 := fixtureRegister(t, r, b, "b-2", lifetime, func(context.Context) error { t.Error("unaffected b notified"); return nil })
	fixtureRegister(t, r, c, "c-1", lifetime, func(context.Context) error { cCloses++; return nil })
	checked = nil
	fail, current[c] = true, 2

	first, err := r.RecheckNext(t.Context(), 2)
	if err != nil || first.Attempted != 2 || first.Unavailable != 1 || first.Notified != 0 || !reflect.DeepEqual(checked, []Principal{a, b}) {
		t.Fatalf("unexpected first pass: %+v (%v)", first, err)
	}
	b1.Release()
	b2.Release()
	second, err := r.RecheckNext(t.Context(), 2)
	if err != nil || second.Attempted != 2 || second.Unavailable != 1 || second.Notified != 1 ||
		!reflect.DeepEqual(checked, []Principal{a, b, c, a}) || aCloses != 0 || cCloses != 1 {
		t.Fatalf("unexpected second pass: %+v (%v)", second, err)
	}
	if r.Stats().Occupancy != 2 {
		t.Fatal("a notification incorrectly released connection capacity")
	}
}

func TestRecheckNextRejectsOverlapAndStopsAtCancellation(t *testing.T) {
	clock := newClock()
	a := fixturePrincipal(t, "tenant", "account-a")
	b := fixturePrincipal(t, "tenant", "account-b")
	entered := make(chan struct{})
	var stall bool
	r := fixtureRegistry(t, generationFunc(func(ctx context.Context, p Principal) (session.Generation, error) {
		if !stall {
			return 1, nil
		}
		if p != a {
			t.Error("canceled pass started an extra authority read")
			return 0, ErrUnavailable
		}
		close(entered)
		<-ctx.Done()
		return 0, ctx.Err()
	}), registryConfig(clock))
	lifetime := fixtureLifetime(t, clock.now().Add(time.Hour), 1)
	for _, p := range []Principal{a, b} {
		fixtureRegister(t, r, p, p.User(), lifetime, func(context.Context) error {
			t.Error("canceled authority result notified a client")
			return nil
		})
	}
	stall = true
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	out := make(chan error, 1)
	go func() {
		pass, err := r.RecheckNext(ctx, 2)
		if pass.Attempted != 1 || pass.Unavailable != 1 {
			t.Errorf("unexpected canceled pass: %+v", pass)
		}
		out <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("first authority read did not start")
	}
	if _, err := r.RecheckNext(t.Context(), 1); !errors.Is(err, ErrUnavailable) {
		t.Fatal("overlapping pass was not refused")
	}
	cancel()
	if err := <-out; !errors.Is(err, context.Canceled) {
		t.Fatal("parent cancellation was not propagated")
	}
}
