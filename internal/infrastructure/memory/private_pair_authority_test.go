package memory

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/domain/session"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

func TestPrivatePairAuthorityAllocatesOneLocatorAfterIndependentGrant(t *testing.T) {
	ctx := t.Context()
	owner, blocks, _, a, b := localBlocksFixture(t)
	p, err := blocks.EnablePrivatePairRead(ctx, [2]bool{true, false})
	if err != nil {
		t.Fatal(err)
	}
	if owner.usedLocked() != 9 {
		t.Fatal("profile did not reserve all bounded slots")
	}
	foreign := a
	foreign.Actor = modPrincipal(t, "tenant-b", a.Actor.Subject.String())
	for _, cred := range []LocalBlockCredential{b, foreign} {
		if evidence, err := p.AuthorizeRead(ctx, cred); evidence != (PrivatePairReadEvidence{}) || err != moderation.ErrAuditDenied {
			t.Fatal("missing DM-read grant or foreign credential was admitted", err)
		}
	}
	if p.state.locator != (message.ID{}) {
		t.Fatal("deny allocated a locator")
	}
	if rev, err := p.ChangeReadGrant(ctx, b.Actor, 1, true); rev != 2 || err != nil {
		t.Fatal(rev, err)
	}
	type result struct {
		id  message.ID
		err error
	}
	results := make(chan result, 8)
	var pending sync.WaitGroup
	for n := range 8 {
		credential := a
		if n%2 == 1 {
			credential = b
		}
		pending.Go(func() {
			evidence, err := p.AuthorizeRead(ctx, credential)
			if err != nil {
				results <- result{err: err}
				return
			}
			id, err := p.ResolveRead(ctx, credential, evidence)
			results <- result{id, err}
		})
	}
	pending.Wait()
	close(results)
	var first message.ID
	for got := range results {
		if got.err != nil || !strings.HasPrefix(got.id.String(), "dm-") || len(got.id.String()) < 29 {
			t.Fatal("missing opaque locator", got.err)
		}
		if first != (message.ID{}) && got.id != first {
			t.Fatal("parallel unordered pair created a second locator")
		}
		first = got.id
	}
	if p.state.seed != (message.ID{}) || p.state.locator != first || owner.usedLocked() != 9 {
		t.Fatal("unexpected allocation state")
	}
}

func TestPrivatePairAuthorityRetiresEvidenceAcrossActualPolicyABA(t *testing.T) {
	ctx := t.Context()
	owner, blocks, accounts, a, b := localBlocksFixture(t)
	p, err := blocks.EnablePrivatePairRead(ctx, [2]bool{true, true})
	if err != nil {
		t.Fatal(err)
	}
	authorize := func(c LocalBlockCredential) PrivatePairReadEvidence {
		t.Helper()
		e, err := p.AuthorizeRead(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	deny := func(cred LocalBlockCredential, e PrivatePairReadEvidence) {
		t.Helper()
		id, err := p.ResolveRead(ctx, cred, e)
		if id != (message.ID{}) || err != moderation.ErrAuditDenied {
			t.Fatal("old or foreign evidence resolved", err)
		}
	}
	a0, b0 := authorize(a), authorize(b)
	loc, err := p.ResolveRead(ctx, a, a0)
	if err != nil || loc == (message.ID{}) {
		t.Fatal(err)
	}
	deny(b, a0)
	otherExpiry := a
	otherExpiry.ExpiresAt = otherExpiry.ExpiresAt.Add(time.Second)
	deny(otherExpiry, a0)
	for i, dir := range [][2]LocalBlockCredential{{a, b}, {b, a}} {
		beforeA, beforeB := authorize(a), authorize(b)
		who, peer := dir[0], dir[1]
		if _, err := blocks.Apply(ctx, who, peer.Actor, blockCmd(fmt.Sprintf("block-%d", i), moderation.Block, 0)); err != nil {
			t.Fatal(err)
		}
		for _, cred := range []LocalBlockCredential{a, b} {
			if _, err := p.AuthorizeRead(ctx, cred); err != moderation.ErrAuditDenied {
				t.Fatal("block leaked read authority", err)
			}
		}
		if _, err := blocks.Apply(ctx, who, peer.Actor, blockCmd(fmt.Sprintf("unblock-%d", i), moderation.Unblock, 1)); err != nil {
			t.Fatal(err)
		}
		deny(a, beforeA)
		deny(b, beforeB)
		deny(a, a0)
		deny(b, b0)
		if got, err := p.ResolveRead(ctx, a, authorize(a)); got != loc || err != nil {
			t.Fatal("unblock changed canonical locator or blocked current fresh evidence", err)
		}
	}
	a1 := authorize(a)
	if _, err := p.ChangeReadGrant(ctx, a.Actor, 1, false); err != nil {
		t.Fatal(err)
	}
	deny(a, a1)
	if _, err := p.ChangeReadGrant(ctx, a.Actor, 2, true); err != nil {
		t.Fatal(err)
	}
	deny(a, a1)
	a2 := authorize(a)
	if gen, err := owner.Generations().CompareAndAdvance(ctx, accounts[1].Principal, 1); gen != 2 || err != nil {
		t.Fatal(gen, err)
	}
	deny(a, a2)
	deny(b, b0)
	if _, err := p.AuthorizeRead(ctx, b); err != moderation.ErrAuditDenied {
		t.Fatal("old recipient credential was reissued", err)
	}
	a3 := authorize(a)
	setLocalBan(t, owner, b.Actor, session.BanIndefinite, time.Time{})
	deny(a, a3)
	if _, err := p.AuthorizeRead(ctx, a); err != moderation.ErrAuditDenied {
		t.Fatal("banned peer was treated as eligible", err)
	}
	setLocalBan(t, owner, b.Actor, session.BanAbsent, time.Time{})
	deny(a, a3)
	expired := a
	expired.ExpiresAt = time.Now()
	if _, err := p.AuthorizeRead(ctx, expired); err != moderation.ErrAuditDenied {
		t.Fatal("expired credential leaked authority", err)
	}
}

func TestPrivatePairAuthorityLifecycleAndBudget(t *testing.T) {
	ctx := t.Context()
	owner, accounts := blockOwner(t, 11)
	blocks, err := owner.EnableLocalOwnBlocks(ctx, accounts)
	if err != nil {
		t.Fatal(err)
	}
	if p, err := blocks.EnablePrivatePairRead(ctx, [2]bool{true, true}); p != nil || err != moderation.ErrUnavailable || owner.usedLocked() != 6 {
		t.Fatal("undersized owner did not preserve preexisting moderation capacity", err)
	}
	_, front, _, a, _ := localBlocksFixture(t)
	_, other, _, _, _ := localBlocksFixture(t)
	p, err := front.EnablePrivatePairRead(ctx, [2]bool{true, true})
	if err != nil {
		t.Fatal(err)
	}
	q, err := other.EnablePrivatePairRead(ctx, [2]bool{true, true})
	if err != nil {
		t.Fatal(err)
	}
	witness, err := p.AuthorizeRead(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.ResolveRead(ctx, a, witness); err != moderation.ErrAuditDenied {
		t.Fatal("other process owner inherited evidence", err)
	}
	local, err := q.AuthorizeRead(ctx, a)
	if err != nil || local.locator == witness.locator {
		t.Fatal("new owner reused locator", err)
	}
	if second, err := front.EnablePrivatePairRead(ctx, [2]bool{true, true}); second != nil || err != moderation.ErrUnavailable {
		t.Fatal("owner allowed duplicate profile", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := p.ResolveRead(canceled, a, witness); err != moderation.ErrUnavailable {
		t.Fatal("canceled resolution leaked", err)
	}
}
