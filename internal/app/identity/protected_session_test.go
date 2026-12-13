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
	ref, err := service.Bind(t.Context(), secret)
	if err != nil {
		t.Fatal(err)
	}
	sender, _ := channel.NewPrivateParticipant(tenant, account.String())
	peer, _ := channel.NewPrivateParticipant(tenant, "peer")
	otherPeer, _ := channel.NewPrivateParticipant(tenant, "other-peer")
	pair, _ := channel.NewPrivatePair(sender, peer)
	differentPair, _ := channel.NewPrivatePair(sender, otherPeer)
	unrelated, _ := channel.NewPrivatePair(peer, otherPeer)
	readsBefore := store.reads
	if _, err := ref.PrivatePairFence(t.Context(), unrelated); err != ErrUnauthenticated || store.reads != readsBefore {
		t.Fatal("foreign private pair reached the authority")
	}
	proof, err := ref.PrivatePairFence(t.Context(), pair)
	if err != nil {
		t.Fatal(err)
	}
	lookup, record, deadline, ok := proof.StorageSnapshot(pair, sender)
	digest, proofTenant, proofAccount := lookup.Keys()
	if !ok || digest != store.digest || proofTenant != tenant || proofAccount != account ||
		record.Actor != actor || !deadline.Equal(expiry) {
		t.Fatal("the private proof did not retain exact session authority")
	}
	for _, direction := range []struct {
		pair   channel.PrivatePair
		sender channel.PrivateParticipant
	}{{pair, peer}, {differentPair, sender}} {
		if _, _, _, ok := proof.StorageSnapshot(direction.pair, direction.sender); ok {
			t.Fatal("the private proof could be reused outside its original direction")
		}
	}
	if strings.Contains(fmt.Sprintf("%#v", proof), fmt.Sprintf("%x", store.digest)) {
		t.Fatal("the private proof leaked through diagnostics")
	}
	before := store.binding
	store.binding.Actor.Generation++
	if stale, err := ref.PrivatePairFence(t.Context(), pair); err != ErrUnauthenticated || stale != (PrivatePairSession{}) {
		t.Fatal("a stale generation acquired a fresh private send proof")
	}
	store.binding = before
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

func TestSealedSessionReferencePinsExactRowAndDeadline(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	account, _ := ParseUserID("account")
	character, _ := message.ParseID("character")
	issuer, _ := message.ParseID("issuer")
	audience, _ := message.ParseID("audience")
	actor := ProtectedActor{Tenant: tenant, Account: account, Character: character, World: world, Generation: 5, Revision: 6}
	store := &protectedStoreFixture{binding: SessionBinding{Actor: actor, Active: true, ValidUntil: now.Add(time.Hour)}}
	auth := protectedAccountFunc(func(context.Context, string) (Authenticated, error) {
		return Authenticated{Tenant: tenant, User: account, ExpiresAt: now.Add(time.Hour)}, nil
	})
	s, err := NewProtectedSessions(auth, store, SessionConfig{Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: time.Minute, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	s.now = func() time.Time { return now }
	token, expiry, err := s.Exchange(t.Context(), "synthetic", character)
	if err != nil {
		t.Fatal(err)
	}
	store.binding.ValidUntil = now.Add(30 * time.Second)
	ref, err := s.Bind(t.Context(), token.Reveal())
	if err != nil {
		t.Fatal(err)
	}
	initial, ok := ref.Initial()
	if !ok || initial.Actor != actor || !initial.ExpiresAt.Equal(store.binding.ValidUntil) || !initial.ExpiresAt.Before(expiry) {
		t.Fatal("connection did not seal the observed exclusive deadline")
	}
	before := store.reads
	store.binding.ValidUntil = now.Add(time.Hour)
	if got, err := ref.Revalidate(t.Context()); err != nil || got != initial || store.reads != before+1 {
		t.Fatal("renewal extended sealed connection or skipped current authority")
	}
	reconnected, err := s.Bind(t.Context(), token.Reveal())
	if err != nil || !ref.SameIssuedSession(reconnected) {
		t.Fatal("the original receipt could not bind a fresh connection to the same exact issued session")
	}
	if ref.SameIssuedSession(SessionReference{}) || (SessionReference{}).SameIssuedSession(SessionReference{}) {
		t.Fatal("an unsealed reference was treated as an issued session")
	}
	room, _ := channel.ParseChannelID("room")
	route, _ := channel.NewWorldChannelKey(tenant, world, room)
	foreignWorld, _ := channel.ParseWorldID("world-b")
	foreignRoute, _ := channel.NewWorldChannelKey(tenant, foreignWorld, room)
	beforeFence := store.reads
	if denied, err := ref.WorldSendFence(t.Context(), foreignRoute); err != ErrUnauthenticated || denied != (WorldSendSession{}) || store.reads != beforeFence {
		t.Fatal("a foreign-world send must not consult authority or produce a write fence")
	}
	fence, err := ref.WorldSendFence(t.Context(), route)
	lookup, issued, deadline, valid := fence.StorageSnapshot()
	digest, lookupTenant, lookupAccount := lookup.Keys()
	if err != nil || !valid || digest != store.digest || lookupTenant != tenant || lookupAccount != account ||
		issued != store.row || !deadline.Equal(initial.ExpiresAt) || store.reads != beforeFence+1 {
		t.Fatal("a world send must carry the freshly validated original session and its exclusive deadline")
	}
	store.binding.Actor.Generation++
	if denied, err := ref.WorldSendFence(t.Context(), route); err != ErrUnauthenticated || denied != (WorldSendSession{}) {
		t.Fatal("a revoked session must not generate a World write fence")
	}
	store.binding.Actor = actor
	old := store.row
	store.row.ExpiresAt = old.ExpiresAt.Add(time.Second)
	replacement, err := s.Bind(t.Context(), token.Reveal())
	if err != nil {
		t.Fatal("fixture replacement is not independently admissible")
	}
	if ref.SameIssuedSession(replacement) {
		t.Fatal("a different issued row inherited the original sealed recovery scope")
	}
	if _, err := ref.Revalidate(t.Context()); err != ErrUnauthenticated {
		t.Fatal("sealed connection accepted a different issued row")
	}
	store.row = old
	now = initial.ExpiresAt
	if _, err := ref.Revalidate(t.Context()); err != ErrUnauthenticated {
		t.Fatal("sealed deadline boundary was not exclusive")
	}
	if _, err := (SessionReference{}).Revalidate(t.Context()); err != ErrUnauthenticated {
		t.Fatal("unsealed reference unexpectedly admitted work")
	}
	now = now.Add(time.Second)
	anotherBearer, _, err := s.Exchange(t.Context(), "synthetic", character)
	if err != nil {
		t.Fatal(err)
	}
	another, err := s.Bind(t.Context(), anotherBearer.Reveal())
	if err != nil || reconnected.SameIssuedSession(another) {
		t.Fatal("a distinct bearer for the same actor inherited the previous recovery scope")
	}
}
