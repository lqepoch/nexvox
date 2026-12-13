package identity

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
)

const (
	issuer        = "https://cognito-idp.us-east-1.amazonaws.com/us-east-1_Example"
	externalSub   = "provider-subject-not-a-local-user"
	fixtureTenant = "authoritative-tenant"
)

type resolveFunc func(context.Context, IssuerSubject) (Binding, error)

func (r resolveFunc) ResolveBinding(ctx context.Context, key IssuerSubject) (Binding, error) {
	return r(ctx, key)
}

type refreshFunc func(context.Context) error

func (r refreshFunc) Refresh(ctx context.Context) error { return r(ctx) }

type verifyFunc func(context.Context, string, time.Time) (cognito.Identity, error)

func (v verifyFunc) Verify(ctx context.Context, raw string, now time.Time) (cognito.Identity, error) {
	return v(ctx, raw, now)
}

type testClock struct {
	mu sync.Mutex
	at time.Time
}

func (c *testClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *testClock) add(by time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(by)
}

func atFixtureTime() time.Time { return time.Unix(1_800_000_000, 0).UTC() }

func fixtureConfig(resolver Resolver) Config {
	tenant, _ := channel.ParseTenantID(fixtureTenant)
	return Config{
		Tenant:   tenant,
		Cognito:  cognito.Config{Issuer: issuer, ClientID: "client", RequiredScopes: []string{"game/chat"}, MaxKeyAge: 40 * time.Second},
		Resolver: resolver, RefreshInterval: 10 * time.Second, RefreshTimeout: time.Second,
		BindingTimeout: time.Second, MaxBindingAge: 30 * time.Second,
	}
}

func validBinding(t *testing.T, clock *testClock, key IssuerSubject) Binding {
	t.Helper()
	tenant, err := channel.ParseTenantID(fixtureTenant)
	if err != nil {
		t.Fatal(err)
	}
	user, err := ParseUserID("authoritative-user")
	if err != nil {
		t.Fatal(err)
	}
	return Binding{External: key, Tenant: tenant, User: user, ObservedAt: clock.now(), ValidUntil: clock.now().Add(time.Minute)}
}

func jwtFixture(t *testing.T, at time.Time, issuer, kid string) (string, []byte) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, (&jose.SignerOptions{}).WithHeader("kid", kid))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := jwt.Signed(signer).Claims(map[string]any{
		"iss": issuer, "sub": externalSub, "token_use": "access", "client_id": "client",
		"scope": "game/chat", "iat": at.Unix(), "exp": at.Add(90 * time.Second).Unix(),
		"tenant": "attacker-tenant", "username": "attacker-user",
	}).Serialize()
	if err != nil {
		t.Fatal(err)
	}
	keys, err := json.Marshal(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{
		{Key: &key.PublicKey, KeyID: kid, Algorithm: "RS256", Use: "sig"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return raw, keys
}

func fakeTicks(ch <-chan time.Time, stopped func()) tickSource {
	return func(time.Duration) (<-chan time.Time, func()) { return ch, stopped }
}

func startFixture(t *testing.T, cfg Config, verifier verifierPort, loader refreshPort, clock *testClock, ticks tickSource) *Authenticator {
	t.Helper()
	a, err := start(t.Context(), cfg, verifier, func(context.Context) (refreshPort, error) { return loader, nil }, clock.now, ticks)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := a.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return a
}

func TestStartupFailsClosedAndHonorsDeadline(t *testing.T) {
	cfg := fixtureConfig(resolveFunc(func(context.Context, IssuerSubject) (Binding, error) {
		return Binding{}, ErrNoBinding
	}))
	for _, invalid := range []Config{
		{},
		func() Config { c := cfg; c.Resolver = nil; return c }(),
		func() Config { c := cfg; c.Tenant = channel.TenantID{}; return c }(),
		func() Config { c := cfg; c.Cognito.ClientID = ""; return c }(),
		func() Config { c := cfg; c.RefreshInterval = c.Cognito.MaxKeyAge; return c }(),
		func() Config { c := cfg; c.BindingTimeout = 10 * time.Second; return c }(),
		func() Config { c := cfg; c.Cognito.Issuer = "https://not-cognito.invalid/pool"; return c }(),
	} {
		if a, err := StartCognito(t.Context(), invalid); a != nil || !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("invalid config admitted or wrong error: %v", err)
		}
	}
	cfg.RefreshTimeout = 20 * time.Millisecond
	verify := verifyFunc(func(context.Context, string, time.Time) (cognito.Identity, error) {
		t.Fatal("startup called the verifier")
		return cognito.Identity{}, nil
	})
	var refreshOwner context.Context
	if a, err := start(t.Context(), cfg, verify, func(owner context.Context) (refreshPort, error) {
		refreshOwner = owner
		return refreshFunc(func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}), nil
	}, time.Now, func(time.Duration) (<-chan time.Time, func()) {
		t.Fatal("a refresh failure started an owner")
		return nil, nil
	}); a != nil || !errors.Is(err, ErrUnavailable) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("startup deadline was not enforced: %v", err)
	}
	if refreshOwner == nil || !errors.Is(refreshOwner.Err(), context.Canceled) {
		t.Fatal("failed startup left the physical refresh owner alive")
	}
}

func TestSignedTokenUsesOnlyTheAuthoritativeLocalBinding(t *testing.T) {
	clock := &testClock{at: atFixtureTime()}
	raw, keys := jwtFixture(t, clock.now(), issuer, "fixture-key")
	key := IssuerSubject{Issuer: issuer, Subject: externalSub}
	resolved := validBinding(t, clock, key)
	var lookups atomic.Int32
	cfg := fixtureConfig(resolveFunc(func(_ context.Context, got IssuerSubject) (Binding, error) {
		lookups.Add(1)
		if got != key {
			t.Fatalf("unsafe binding lookup: %+v", got)
		}
		return resolved, nil
	}))
	v, err := cognito.New(cfg.Cognito)
	if err != nil {
		t.Fatal(err)
	}
	a := startFixture(t, cfg, v, refreshFunc(func(context.Context) error {
		return v.ReplaceJWKS(keys, clock.now())
	}), clock, fakeTicks(make(chan time.Time), func() {}))

	id, err := a.Authenticate(t.Context(), raw)
	if err != nil || id.Tenant != resolved.Tenant || id.User != resolved.User ||
		!id.ExpiresAt.Equal(resolved.ObservedAt.Add(cfg.MaxBindingAge)) || lookups.Load() != 1 {
		t.Fatalf("wrong local result: %+v, %v; lookups=%d", id, err, lookups.Load())
	}
	if _, err := a.Authenticate(t.Context(), "bad.jwt.input"); !errors.Is(err, ErrUnauthenticated) || lookups.Load() != 1 {
		t.Fatalf("invalid JWT reached binding authority: %v", err)
	}
}

func TestBindingRejectsStaleForeignMalformedOrMissing(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*Binding) error
		want   error
	}{
		{"wrong issuer", func(b *Binding) error { b.External.Issuer = "https://other.invalid"; return nil }, ErrUnavailable},
		{"wrong subject", func(b *Binding) error { b.External.Subject = "other-user"; return nil }, ErrUnavailable},
		{"stale observation", func(b *Binding) error { b.ObservedAt = b.ObservedAt.Add(-time.Minute); return nil }, ErrUnavailable},
		{"future observation", func(b *Binding) error { b.ObservedAt = b.ObservedAt.Add(time.Second); return nil }, ErrUnavailable},
		{"expired lease", func(b *Binding) error { b.ValidUntil = b.ObservedAt; return nil }, ErrUnavailable},
		{"missing lease", func(b *Binding) error { b.ValidUntil = time.Time{}; return nil }, ErrUnavailable},
		{"missing user", func(b *Binding) error { b.User = UserID{}; return nil }, ErrUnavailable},
		{"same-user foreign tenant binding", func(b *Binding) error {
			tenant, err := channel.ParseTenantID("other-tenant")
			b.Tenant = tenant
			return err
		}, ErrUnavailable},
		{"missing tenant", func(b *Binding) error { b.Tenant = channel.TenantID{}; return nil }, ErrUnavailable},
		{"authority outage", func(*Binding) error { return errors.New("private storage detail") }, ErrUnavailable},
		{"revoked", func(*Binding) error { return fmt.Errorf("wrapped: %w", ErrNoBinding) }, ErrUnauthenticated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := &testClock{at: atFixtureTime()}
			key := IssuerSubject{Issuer: issuer, Subject: externalSub}
			resolved := validBinding(t, clock, key)
			cfg := fixtureConfig(resolveFunc(func(context.Context, IssuerSubject) (Binding, error) {
				err := tc.mutate(&resolved)
				return resolved, err
			}))
			verifier := verifyFunc(func(context.Context, string, time.Time) (cognito.Identity, error) {
				return cognito.Identity{Issuer: issuer, Subject: externalSub, ExpiresAt: clock.now().Add(time.Minute)}, nil
			})
			a := startFixture(t, cfg, verifier, refreshFunc(func(context.Context) error { return nil }), clock, fakeTicks(make(chan time.Time), func() {}))
			if _, err := a.Authenticate(t.Context(), "fixture"); !errors.Is(err, tc.want) {
				t.Fatalf("expected %v, got %v", tc.want, err)
			}
		})
	}
}

func TestPeriodicRefreshFailureCannotExtendTrustThenRotationRecovers(t *testing.T) {
	clock := &testClock{at: atFixtureTime()}
	raw, keys := jwtFixture(t, clock.now(), issuer, "old")
	rotated, newKeys := jwtFixture(t, clock.now(), issuer, "new")
	ticks := make(chan time.Time, 1)
	seen := make(chan int, 3)
	stop := make(chan struct{})
	cfg := fixtureConfig(resolveFunc(func(_ context.Context, key IssuerSubject) (Binding, error) {
		return validBinding(t, clock, key), nil
	}))
	v, err := cognito.New(cfg.Cognito)
	if err != nil {
		t.Fatal(err)
	}
	attempt := 0
	a := startFixture(t, cfg, v, refreshFunc(func(context.Context) (err error) {
		attempt++
		defer func() { seen <- attempt }()
		switch attempt {
		case 1:
			return v.ReplaceJWKS(keys, clock.now())
		case 2:
			return errors.New("synthetic refresh outage")
		default:
			return v.ReplaceJWKS(newKeys, clock.now())
		}
	}), clock, fakeTicks(ticks, func() { close(stop) }))
	await := func(want int) {
		t.Helper()
		select {
		case got := <-seen:
			if want != got {
				t.Fatalf("refresh count = %d, want %d", got, want)
			}
		case <-time.After(time.Second):
			t.Fatal("owner did not process refresh")
		}
	}
	await(1)
	clock.add(10 * time.Second)
	ticks <- clock.now()
	await(2)
	if _, err := a.Authenticate(t.Context(), raw); err != nil {
		t.Fatalf("unexpired last good snapshot failed: %v", err)
	}
	clock.add(30 * time.Second)
	if _, err := a.Authenticate(t.Context(), raw); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("stale snapshot remained authorized: %v", err)
	}
	ticks <- clock.now()
	await(3)
	if _, err := a.Authenticate(t.Context(), rotated); err != nil {
		t.Fatalf("rotation did not restore trust: %v", err)
	}
	if _, err := a.Authenticate(t.Context(), raw); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("old key was not replaced: %v", err)
	}
	if err := a.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stop:
	default:
		t.Fatal("ticker was not stopped before close returned")
	}
	if _, err := a.Authenticate(t.Context(), rotated); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("auth admitted after owner close: %v", err)
	}
}

func TestBindingResultRechecksKeysAndCloseCancelsWork(t *testing.T) {
	t.Run("key rotation while resolving", func(t *testing.T) {
		clock := &testClock{at: atFixtureTime()}
		raw, keys := jwtFixture(t, clock.now(), issuer, "old")
		_, newer := jwtFixture(t, clock.now(), issuer, "new")
		var v *cognito.Verifier
		cfg := fixtureConfig(resolveFunc(func(_ context.Context, key IssuerSubject) (Binding, error) {
			clock.add(time.Second)
			if err := v.ReplaceJWKS(newer, clock.now()); err != nil {
				t.Fatal(err)
			}
			return validBinding(t, clock, key), nil
		}))
		var err error
		v, err = cognito.New(cfg.Cognito)
		if err != nil {
			t.Fatal(err)
		}
		a := startFixture(t, cfg, v, refreshFunc(func(context.Context) error {
			return v.ReplaceJWKS(keys, clock.now())
		}), clock, fakeTicks(make(chan time.Time), func() {}))
		if _, err := a.Authenticate(t.Context(), raw); !errors.Is(err, ErrUnauthenticated) {
			t.Fatalf("in-flight grant used removed key: %v", err)
		}
	})
	t.Run("close while resolving and refreshing", func(t *testing.T) {
		clock := &testClock{at: atFixtureTime()}
		resolveEntered, refreshEntered := make(chan struct{}), make(chan struct{})
		cfg := fixtureConfig(resolveFunc(func(ctx context.Context, _ IssuerSubject) (Binding, error) {
			close(resolveEntered)
			<-ctx.Done()
			return Binding{}, ctx.Err()
		}))
		ticks := make(chan time.Time, 1)
		verifier := verifyFunc(func(context.Context, string, time.Time) (cognito.Identity, error) {
			return cognito.Identity{Issuer: issuer, Subject: externalSub, ExpiresAt: clock.now().Add(time.Minute)}, nil
		})
		var refreshes int
		a := startFixture(t, cfg, verifier, refreshFunc(func(ctx context.Context) error {
			refreshes++
			if refreshes == 1 {
				return nil
			}
			close(refreshEntered)
			<-ctx.Done()
			return ctx.Err()
		}), clock, fakeTicks(ticks, func() {}))
		result := make(chan error, 1)
		go func() { _, err := a.Authenticate(t.Context(), "fixture"); result <- err }()
		ticks <- clock.now()
		timeout, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		for _, entered := range []<-chan struct{}{resolveEntered, refreshEntered} {
			select {
			case <-entered:
			case <-timeout.Done():
				t.Fatal("owner did not start pending work")
			}
		}
		if err := a.Close(timeout); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-result:
			if !errors.Is(err, ErrUnavailable) || !errors.Is(err, context.Canceled) {
				t.Fatalf("pending authority call did not cancel: %v", err)
			}
		case <-timeout.Done():
			t.Fatal("authority call did not release after shutdown")
		}
	})
}

func TestCredentialEdgesAndResolverBudget(t *testing.T) {
	clock := &testClock{at: atFixtureTime()}
	cfg := fixtureConfig(resolveFunc(func(ctx context.Context, key IssuerSubject) (Binding, error) {
		<-ctx.Done()
		return Binding{}, ctx.Err()
	}))
	cfg.BindingTimeout = 20 * time.Millisecond
	verifier := verifyFunc(func(_ context.Context, raw string, now time.Time) (cognito.Identity, error) {
		id := cognito.Identity{Issuer: issuer, Subject: externalSub, ExpiresAt: now.Add(time.Minute)}
		if raw == "foreign" {
			id.Issuer = "https://foreign.invalid"
		}
		return id, nil
	})
	a := startFixture(t, cfg, verifier, refreshFunc(func(context.Context) error { return nil }), clock, fakeTicks(make(chan time.Time), func() {}))
	if _, err := a.Authenticate(t.Context(), ""); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("empty credential: %v", err)
	}
	if _, err := a.Authenticate(t.Context(), "foreign"); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("wrong issuer: %v", err)
	}
	if _, err := a.Authenticate(t.Context(), "known"); !errors.Is(err, ErrUnavailable) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("authority wait not bounded: %v", err)
	}
	if _, err := (&Authenticator{}).Authenticate(t.Context(), "known"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("zero authenticator was available: %v", err)
	}
	if err := (&Authenticator{}).Close(t.Context()); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("closing a zero authenticator succeeded: %v", err)
	}
}
