package memory

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/domain/session"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

func auditedOwner(t *testing.T, limit int) (*AuditedModeration[sessionregistry.Principal], moderation.AuditBinding, sessionregistry.Principal) {
	t.Helper()
	a := modPrincipal(t, "tenant-a", "owner")
	b := modPrincipal(t, "tenant-a", "peer")
	owner := generationPrincipal(t, "tenant-a", "owner")
	other := generationPrincipal(t, "tenant-a", "peer")
	store, err := NewAuditedModeration[sessionregistry.Principal](limit, moderation.AuditConfig{Key: [32]byte{123}, Timeout: time.Second, MaxMute: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []sessionregistry.Principal{owner, other} {
		gen, err := store.Generations().Initialize(t.Context(), p)
		requireGeneration(t, gen, err, 1, nil)
	}
	rev, err := store.ChangeGrant(t.Context(), a, b, moderation.Block, 0, true)
	if err != nil || rev != 1 {
		t.Fatalf("trusted fixture grant: %d %v", rev, err)
	}
	return store, moderation.AuditBinding{Actor: a, Peer: b, Generation: 1, GrantRevision: 1}, owner
}

func TestAuditedMemoryGrantABAAndRealSessionRevocation(t *testing.T) {
	a, b, principal := auditedOwner(t, 12)
	ctx := t.Context()
	command := moderation.AuditedCommand{CommandID: "keep", Mutation: moderation.Mutation{Change: moderation.Block}}
	if gen, err := a.Apply(ctx, b, command); err != nil || gen != 1 {
		t.Fatalf("actual edge acceptance: %d %v", gen, err)
	}
	if n := len(a.records); n != 1 {
		t.Fatalf("unexpected audit records: %d", n)
	}
	for expected, allowed := range []bool{false, true} {
		prior := uint64(expected + 1)
		rev, err := a.ChangeGrant(ctx, b.Actor, b.Peer, moderation.Block, prior, allowed)
		if err != nil || rev != prior+1 {
			t.Fatalf("grant change: %d %v", rev, err)
		}
	}
	if _, err := a.ChangeGrant(ctx, b.Actor, b.Peer, moderation.Block, 1, true); err != moderation.ErrConflict {
		t.Fatalf("old grant recreated a version: %v", err)
	}
	if got, err := a.Apply(ctx, b, command); got != 0 || err != moderation.ErrAuditDenied {
		t.Fatalf("old grant retrieved existing receipt after reallow: %d %v", got, err)
	}
	b.GrantRevision = 3
	if got, err := a.Apply(ctx, b, command); got != 1 || err != nil || len(a.records) != 1 {
		t.Fatalf("freshly authorized replay did not recover the exact original: %d %v", got, err)
	}
	gen, err := a.Generations().CompareAndAdvance(ctx, principal, 1)
	requireGeneration(t, gen, err, 2, nil)
	if got, err := a.Apply(ctx, b, command); got != 0 || err != moderation.ErrAuditDenied {
		t.Fatalf("revoked exact actor retrieved existing receipt: %d %v", got, err)
	}
	// A different tenant with the same name and an independently current session
	// cannot borrow the original grant or see its acceptance receipt.
	// 不同租户同名主体即使持有独立有效会话，也不能借用原授权或读取其回执。
	foreign := generationPrincipal(t, "tenant-b", "owner")
	foreignPeer := generationPrincipal(t, "tenant-b", "peer")
	for _, p := range []sessionregistry.Principal{foreign, foreignPeer} {
		current, err := a.Generations().Initialize(ctx, p)
		requireGeneration(t, current, err, 1, nil)
		current, err = a.Generations().CurrentGeneration(ctx, p)
		requireGeneration(t, current, err, 1, nil)
	}
	wrong := b
	wrong.Actor = modPrincipal(t, "tenant-b", "owner")
	wrong.Peer = modPrincipal(t, "tenant-b", "peer")
	wrong.Generation = 1
	prior := maps.Clone(a.records)
	if seq, err := a.Apply(ctx, wrong, command); seq != 0 || err != moderation.ErrAuditDenied || len(prior) != 1 || !maps.Equal(prior, a.records) {
		t.Fatalf("foreign tenant inherited another tenant's grant or altered its receipt: %d %v", seq, err)
	}

	svc := modService(t, a.Review(), time.Now)
	expectModeration(t, svc, b.Actor, b.Peer, moderation.Send, moderation.Conceal)
	expectModeration(t, svc, b.Peer, b.Actor, moderation.History, moderation.Conceal)
	if _, err := svc.Apply(ctx, b.Actor, b.Peer, moderation.Mutation{Change: moderation.Unblock, ExpectedRevision: 1}); err != moderation.ErrUnavailable {
		t.Fatalf("legacy service bypassed audit: %v", err)
	}
}

func TestAuditedMemorySharedRetentionCapacityIsAtomic(t *testing.T) {
	// Two account generations, two grants, one pair, and two event/receipt units.
	// 两条账户代次、两条授权、一个关系，以及两个事件/回执容量单位。
	a, b, _ := auditedOwner(t, 7)
	ctx := t.Context()
	if rev, err := a.ChangeGrant(ctx, b.Actor, b.Peer, moderation.Unblock, 0, true); err != nil || rev != 1 {
		t.Fatalf("unblock grant: %d %v", rev, err)
	}
	initial := moderation.AuditedCommand{CommandID: "initial", Mutation: moderation.Mutation{Change: moderation.Block}}
	if v, err := a.Apply(ctx, b, initial); err != nil || v != 1 {
		t.Fatalf("initial block: %d %v", v, err)
	}
	repo := a.Review()
	pair := modKey(t, repo, b.Actor, b.Peer)
	before, err := repo.Load(ctx, pair)
	if err != nil {
		t.Fatal(err)
	}
	if v, err := a.Apply(ctx, b, moderation.AuditedCommand{CommandID: "new", Mutation: moderation.Mutation{Change: moderation.Unblock, ExpectedRevision: 1}}); v != 0 || err != moderation.ErrUnavailable {
		t.Fatalf("full capacity permitted new write: %d %v", v, err)
	}
	after, err := repo.Load(ctx, pair)
	if err != nil || before != after || len(a.records) != 1 || a.usedLocked() != 7 {
		t.Fatal("rejected transaction altered edge or audit/receipt retention")
	}
	extra := generationPrincipal(t, "tenant-a", "extra-account")
	if _, err := a.Generations().Initialize(ctx, extra); !errors.Is(err, ErrSessionGenerationFull) {
		t.Fatalf("account initialization exceeded shared cap: %v", err)
	}
	if v, err := a.Apply(ctx, b, initial); err != nil || v != 1 || len(a.records) != 1 {
		t.Fatalf("capacity removed existing receipt: %d %v", v, err)
	}
}

func TestAuditedMemoryCommitOrdersWithRealGenerationAdvance(t *testing.T) {
	a, b, p := auditedOwner(t, 8)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	goNow := make(chan struct{})
	advanced := make(chan error, 1)
	applied := make(chan error, 1)
	command := moderation.AuditedCommand{CommandID: "race", Mutation: moderation.Mutation{Change: moderation.Block}}
	go func() {
		<-goNow
		v, err := a.Generations().CompareAndAdvance(ctx, p, session.Generation(1))
		if err == nil && v != 2 {
			err = errors.New("wrong generation")
		}
		advanced <- err
	}()
	go func() { <-goNow; _, err := a.Apply(ctx, b, command); applied <- err }()
	close(goNow)
	for _, w := range []struct {
		result  <-chan error
		canDeny bool
	}{{advanced, false}, {applied, true}} {
		select {
		case err := <-w.result:
			if err != nil && (!w.canDeny || err != moderation.ErrAuditDenied) {
				t.Fatalf("unexpected race outcome: %v", err)
			}
			if w.canDeny && (err == nil && len(a.records) != 1 || err != nil && len(a.records) != 0) {
				t.Fatalf("commit result and audit presence disagree: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("race did not settle")
		}
	}
	if _, err := a.Apply(ctx, b, command); err != moderation.ErrAuditDenied {
		t.Fatalf("old generation used after race: %v", err)
	}
}
