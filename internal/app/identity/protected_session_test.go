package identity

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type protectedAccountFunc func(context.Context, string) (Authenticated, error)

func (f protectedAccountFunc) Authenticate(ctx context.Context, raw string) (Authenticated, error) {
	return f(ctx, raw)
}

type protectedStoreFixture struct {
	binding SessionBinding
	digest  SessionDigest
	row     IssuedSession
	reads   int
	issues  int
	fail    error
}

func (f *protectedStoreFixture) CurrentBinding(context.Context, channel.TenantID, UserID) (SessionBinding, error) {
	return f.binding, nil
}

func (f *protectedStoreFixture) Issue(_ context.Context, digest SessionDigest, record IssuedSession, binding SessionBinding) error {
	f.issues++
	if binding != f.binding {
		return errors.New("wrong binding")
	}
	if f.fail != nil {
		return f.fail
	}
	f.row, f.digest = record, digest
	return nil
}

func (f *protectedStoreFixture) Read(_ context.Context, digest SessionDigest) (IssuedSession, SessionBinding, error) {
	f.reads++
	if digest != f.digest || f.row == (IssuedSession{}) {
		return IssuedSession{}, SessionBinding{}, ErrNoBinding
	}
	return f.row, f.binding, nil
}

func TestProtectedSessionUsesOpaqueBearerAndExactAuthority(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	tenant, _ := channel.ParseTenantID("tenant-a")
	world, _ := channel.ParseWorldID("world-a")
	account, _ := ParseUserID("account-a")
	character, _ := message.ParseID("character-a")
	producer, _ := message.ParseID("issuer-a")
	audience, _ := message.ParseID("audience-a")
	actor := ProtectedActor{Tenant: tenant, Account: account, Character: character, World: world, Generation: 7, Revision: 11}
	store := &protectedStoreFixture{binding: SessionBinding{Actor: actor, Active: true, ValidUntil: now.Add(20 * time.Second)}}
	cfg := SessionConfig{Tenant: tenant, Issuer: producer, Audience: audience, Lifetime: time.Minute, Timeout: time.Second}
	providerCalls := 0
	auth := protectedAccountFunc(func(ctx context.Context, raw string) (Authenticated, error) {
		providerCalls++
		if _, ok := ctx.Deadline(); !ok || raw != "owner-fixture" {
			return Authenticated{}, ErrUnauthenticated
		}
		return Authenticated{Tenant: tenant, User: account, ExpiresAt: now.Add(30 * time.Second)}, nil
	})
	service, err := NewProtectedSessions(auth, store, cfg)
	if err != nil {
		t.Fatal(err)
	}
	service.now = func() time.Time { return now }
	dead, cancel := context.WithCancel(t.Context())
	cancel()
	if token, _, err := service.Exchange(dead, "owner-fixture", character); err != ErrUnavailable || token.Reveal() != "" || providerCalls != 0 {
		t.Fatal("canceled exchange reached provider or disclosed a token")
	}
	store.fail = errors.New("private authority failure")
	if token, expiry, err := service.Exchange(t.Context(), "owner-fixture", character); err != ErrUnavailable ||
		token.Reveal() != "" || !expiry.IsZero() || store.issues != 1 {
		t.Fatal("ambiguous exchange did not fail closed")
	}
	store.fail = nil
	token, expiry, err := service.Exchange(t.Context(), "owner-fixture", character)
	if err != nil || !expiry.Equal(store.binding.ValidUntil) || store.issues != 2 {
		t.Fatal("wrong exchange lifetime")
	}
	secret := token.Reveal()
	bytes, err := base64.RawURLEncoding.Strict().DecodeString(secret)
	if err != nil || len(bytes) != sessionEntropy || sha256.Sum256(bytes) != store.digest {
		t.Fatal("bearer is not canonical or did not map to its stored digest")
	}
	for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
		if strings.Contains(fmt.Sprintf(format, token), secret) {
			t.Fatal("bearer leaked through generic formatting")
		}
	}
	if _, err := service.Validate(t.Context(), secret+"="); err != ErrUnauthenticated || store.reads != 0 {
		t.Fatal("noncanonical bearer reached authority")
	}
	if active, err := service.Validate(t.Context(), secret); err != nil || active.Actor != actor || !active.ExpiresAt.Equal(expiry) {
		t.Fatal("exact authority did not validate")
	}
	before := store.binding
	for _, edit := range []func(*SessionBinding){
		func(b *SessionBinding) { b.Active = false },
		func(b *SessionBinding) { b.Actor.Generation++ },
		func(b *SessionBinding) { b.Actor.Revision++ },
		func(b *SessionBinding) { b.ValidUntil = now },
	} {
		store.binding = before
		edit(&store.binding)
		if active, err := service.Validate(t.Context(), secret); err != ErrUnauthenticated || active != (ActiveSession{}) {
			t.Fatal("changed authority did not invalidate bearer")
		}
	}
	store.binding = before
	other := cfg
	other.Audience, _ = message.ParseID("different-audience")
	foreignAudience, err := NewProtectedSessions(auth, store, other)
	if err != nil {
		t.Fatal(err)
	}
	foreignAudience.now = service.now
	if _, err := foreignAudience.Validate(t.Context(), secret); err != ErrUnauthenticated {
		t.Fatal("different audience accepted")
	}
	now = expiry
	if _, err := service.Validate(t.Context(), secret); err != ErrUnauthenticated {
		t.Fatal("exclusive expiry accepted")
	}
	reads := store.reads
	now = expiry.Add(-time.Second)
	if _, err := service.Validate(t.Context(), secret); err != ErrUnavailable || store.reads != reads {
		t.Fatal("wall clock rollback revived expired credential or reached authority")
	}
}

type protectedLaggingDeadline struct {
	context.Context
	deadline time.Time
}

func (c protectedLaggingDeadline) Deadline() (time.Time, bool) { return c.deadline, true }

func TestProtectedSessionEffectiveDeadlineDoesNotWaitForCancellation(t *testing.T) {
	authorityTime := time.Unix(1_800_000_000, 0).UTC()
	s := &ProtectedSessions{now: func() time.Time { return authorityTime }}
	clock := time.Now()
	ctx := protectedLaggingDeadline{t.Context(), clock.Add(-time.Minute)}
	if ctx.Err() != nil {
		t.Fatal("fixture cancellation is already published")
	}
	if _, valid := s.sample(ctx); valid {
		t.Fatal("effective deadline passed but authority/issue/read could still complete")
	}
	ctx.deadline = clock.Add(time.Minute)
	if got, valid := s.sample(ctx); !valid || !got.Equal(authorityTime) {
		t.Fatal("separate authority clock contaminated the live operation budget")
	}
}
