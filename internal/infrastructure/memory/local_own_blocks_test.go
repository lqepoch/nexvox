package memory

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/domain/session"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

func blockOwner(t *testing.T, cap int) (*AuditedModeration[sessionregistry.Principal], [2]LocalBlockAccount[sessionregistry.Principal]) {
	t.Helper()
	owner, err := NewAuditedModeration[sessionregistry.Principal](cap, moderation.AuditConfig{
		Key: [32]byte{123}, Timeout: time.Second, MaxMute: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	return owner, [2]LocalBlockAccount[sessionregistry.Principal]{
		{Principal: generationPrincipal(t, "tenant-a", "account-a")},
		{Principal: generationPrincipal(t, "tenant-a", "account-b")},
	}
}

func localBlocksFixture(t *testing.T) (*AuditedModeration[sessionregistry.Principal], *LocalOwnBlocks[sessionregistry.Principal], [2]LocalBlockAccount[sessionregistry.Principal], LocalBlockCredential, LocalBlockCredential) {
	t.Helper()
	owner, accounts := blockOwner(t, 20)
	settings, err := owner.EnableLocalOwnBlocks(t.Context(), accounts)
	if err != nil {
		t.Fatal(err)
	}
	expiry := time.Now().Add(time.Minute)
	a := LocalBlockCredential{modPrincipal(t, "tenant-a", "account-a"), 1, expiry}
	b := LocalBlockCredential{modPrincipal(t, "tenant-a", "account-b"), 1, expiry}
	return owner, settings, accounts, a, b
}

func blockCmd(id string, action moderation.Change, revision uint64) moderation.AuditedCommand {
	return moderation.AuditedCommand{CommandID: id, Mutation: moderation.Mutation{Change: action, ExpectedRevision: revision}}
}

func TestLocalOwnBlocksAreOutgoingAndAudited(t *testing.T) {
	owner, settings, _, a, b := localBlocksFixture(t)
	ctx := t.Context()
	expect := func(t *testing.T, credential LocalBlockCredential, want []OwnBlock) {
		t.Helper()
		got, err := settings.List(ctx, credential)
		if err != nil || got == nil || !slices.Equal(got, want) {
			t.Fatalf("outgoing list mismatch: %v, %v", got, err)
		}
	}
	expect(t, a, nil)
	expect(t, b, nil)
	first := blockCmd("do-block", moderation.Block, 0)
	for range 2 {
		if revision, err := settings.Apply(ctx, a, b.Actor, first); revision != 1 || err != nil {
			t.Fatalf("same receipt was not returned: %d, %v", revision, err)
		}
	}
	if len(owner.records) != 1 {
		t.Fatal("replay duplicated audit record")
	}
	expect(t, a, []OwnBlock{{b.Actor.Subject, 1}})
	expect(t, b, nil)
	if revision, err := settings.Apply(ctx, b, a.Actor, blockCmd("own-lift", moderation.Unblock, 0)); revision != 1 || err != nil {
		t.Fatalf("owner could not update its own edge: %d, %v", revision, err)
	}
	expect(t, a, []OwnBlock{{b.Actor.Subject, 1}})
	expect(t, b, nil)
	if revision, err := settings.Apply(ctx, a, b.Actor, blockCmd("do-block", moderation.Unblock, 1)); revision != 0 || err != moderation.ErrConflict {
		t.Fatalf("changed replay mutated state: %d, %v", revision, err)
	}
	if revision, err := settings.Apply(ctx, b, a.Actor, blockCmd("b-block", moderation.Block, 1)); revision != 2 || err != nil {
		t.Fatalf("independent reverse block failed: %d, %v", revision, err)
	}
	setLocalBan(t, owner, b.Actor, session.BanIndefinite, time.Time{})
	expect(t, a, []OwnBlock{{b.Actor.Subject, 1}})
	if revision, err := settings.Apply(ctx, a, b.Actor, blockCmd("a-lift", moderation.Unblock, 1)); revision != 2 || err != nil {
		t.Fatalf("peer ban altered ability to remove outgoing block: %d, %v", revision, err)
	}
	expect(t, a, nil)
	if got, err := settings.List(ctx, b); got != nil || err != moderation.ErrAuditDenied {
		t.Fatal("banned actor obtained an own list")
	}
	if len(owner.records) != 4 {
		t.Fatalf("unexpected exact audit record count: %d", len(owner.records))
	}
	row, err := owner.Review().Load(ctx, settings.profile.pair)
	if err != nil || row.First.Blocked || !row.Second.Blocked || row.First.Revision != 2 || row.Second.Revision != 2 {
		t.Fatal("own mutation changed reverse edge")
	}
}

func setLocalBan(t *testing.T, owner *AuditedModeration[sessionregistry.Principal], actor moderation.Principal, kind session.AccountBan, expiry time.Time) {
	t.Helper()
	key, err := moderationAccountKey(actor)
	if err != nil {
		t.Fatal(err)
	}
	if err := owner.moderation.lock(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer owner.moderation.unlock()
	row := owner.sessions.rows[key]
	row.ban, row.banExpires = kind, expiry
	row.banRevision++
	owner.sessions.rows[key] = row
}

func TestLocalOwnBlocksDeniesExpiredRevokedForeignAndLegacy(t *testing.T) {
	owner, settings, accounts, a, b := localBlocksFixture(t)
	ctx := t.Context()
	command := blockCmd("same-id", moderation.Block, 0)
	if rev, err := settings.Apply(ctx, a, b.Actor, command); rev != 1 || err != nil {
		t.Fatal(rev, err)
	}
	if rev, err := owner.Apply(ctx, moderation.AuditBinding{Actor: a.Actor, Peer: b.Actor, Generation: 1, GrantRevision: 1}, command); rev != 0 || err != moderation.ErrAuditDenied {
		t.Fatal("legacy owner call bypassed the protected profile")
	}
	foreign := modPrincipal(t, "tenant-b", "account-b")
	for _, check := range []struct {
		name string
		edit func(*LocalBlockCredential)
	}{
		{"expired", func(c *LocalBlockCredential) { c.ExpiresAt = time.Now().Add(-time.Second) }},
		{"foreign", func(c *LocalBlockCredential) { c.Actor = foreign }},
		{"future-generation", func(c *LocalBlockCredential) { c.Generation++ }},
		{"missing-generation", func(c *LocalBlockCredential) { c.Generation = 0 }},
	} {
		t.Run(check.name, func(t *testing.T) {
			cred := a
			check.edit(&cred)
			if out, err := settings.List(t.Context(), cred); out != nil || err != moderation.ErrAuditDenied {
				t.Fatalf("unverified list: %v %v", out, err)
			}
			if rev, err := settings.Apply(t.Context(), cred, b.Actor, command); rev != 0 || err != moderation.ErrAuditDenied {
				t.Fatalf("unverified replay: %d %v", rev, err)
			}
		})
	}
	for _, peer := range []moderation.Principal{a.Actor, foreign, {}} {
		if rev, err := settings.Apply(ctx, a, peer, command); rev != 0 || err != moderation.ErrAuditDenied {
			t.Fatal("foreign/self/unknown target not concealed")
		}
	}
	if rev, err := settings.Apply(ctx, a, b.Actor, blockCmd("no-mute", moderation.Mute, 1)); rev != 0 || err != moderation.ErrAuditDenied {
		t.Fatal("ungranted operation reached audited owner")
	}
	setLocalBan(t, owner, a.Actor, session.BanTimed, time.Now().Add(time.Minute))
	if rev, err := settings.Apply(ctx, a, b.Actor, command); rev != 0 || err != moderation.ErrAuditDenied {
		t.Fatal("banned actor obtained a replay receipt")
	}
	setLocalBan(t, owner, a.Actor, session.BanTimed, time.Now().Add(-time.Second))
	if got, err := settings.List(ctx, a); len(got) != 1 || err != nil {
		t.Fatal("expired ban should not conceal own active setting", err)
	}
	if gen, err := owner.Generations().CompareAndAdvance(ctx, accounts[0].Principal, 1); gen != 2 || err != nil {
		t.Fatal(gen, err)
	}
	if rev, err := settings.Apply(ctx, a, b.Actor, command); rev != 0 || err != moderation.ErrAuditDenied {
		t.Fatal("revoked credential replayed receipt")
	}
	if got, err := settings.List(ctx, a); got != nil || err != moderation.ErrAuditDenied {
		t.Fatal("revoked credential obtained list")
	}
	if len(owner.records) != 1 {
		t.Fatal("invalid calls wrote extra audit outcomes")
	}
}

func TestLocalOwnBlocksCurrentAuthorizationAfterGateContention(t *testing.T) {
	owner, settings, _, a, b := localBlocksFixture(t)
	ctx := t.Context()
	key, _ := moderationAccountKey(a.Actor)
	if err := owner.moderation.lock(ctx); err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{}, 2)
	var wg sync.WaitGroup
	wg.Go(func() {
		ready <- struct{}{}
		rev, err := settings.Apply(ctx, a, b.Actor, blockCmd("waited", moderation.Block, 0))
		if rev != 0 || err != moderation.ErrAuditDenied {
			t.Errorf("mutation accepted stale authority during wait: %d %v", rev, err)
		}
	})
	wg.Go(func() {
		ready <- struct{}{}
		if got, err := settings.List(ctx, a); got != nil || err != moderation.ErrAuditDenied {
			t.Errorf("list accepted stale authority during wait: %v %v", got, err)
		}
	})
	<-ready
	<-ready
	// Represents a trusted ban becoming current while both operations are waiting.
	// 表示两个操作等待期间，可信封禁成为当前状态。
	row := owner.sessions.rows[key]
	row.ban, row.banRevision = session.BanIndefinite, row.banRevision+1
	owner.sessions.rows[key] = row
	owner.moderation.unlock()
	wg.Wait()
	if len(owner.records) != 0 || len(owner.moderation.rows) != 0 {
		t.Fatal("denied concurrent operations changed audit or state")
	}

	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	if got, err := settings.List(ctx, a); got != nil || err != moderation.ErrUnavailable {
		t.Fatal("expired caller deadline reached data")
	}
}

func TestLocalOwnBlocksBootstrapIsFreshAndAtomic(t *testing.T) {
	ctx := t.Context()
	owner, accounts := blockOwner(t, 8)
	if _, err := owner.EnableLocalOwnBlocks(ctx, accounts); err != moderation.ErrUnavailable || owner.usedLocked() != 0 {
		t.Fatal("insufficient capacity partially provisioned local authority")
	}
	owner, accounts = blockOwner(t, 10)
	bad := accounts
	bad[1] = bad[0]
	if _, err := owner.EnableLocalOwnBlocks(ctx, bad); err != moderation.ErrInvalid || owner.usedLocked() != 0 {
		t.Fatal("duplicate accounts changed owner")
	}
	bad = accounts
	bad[1].Principal = generationPrincipal(t, "tenant-b", "account-b")
	if _, err := owner.EnableLocalOwnBlocks(ctx, bad); err != moderation.ErrInvalid || owner.usedLocked() != 0 {
		t.Fatal("cross-tenant bootstrap changed owner")
	}
	if gen, err := owner.Generations().Initialize(ctx, accounts[0].Principal); gen != 1 || err != nil {
		t.Fatal(gen, err)
	}
	if _, err := owner.EnableLocalOwnBlocks(ctx, accounts); err != moderation.ErrUnavailable || owner.usedLocked() != 1 {
		t.Fatal("bootstrap revived or overwrote existing unknown authority")
	}
}
