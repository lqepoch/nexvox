package privatepolicy

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

func TestPrivateHistoryPolicyAfterUnblockStillRequiresFreshExactPermission(t *testing.T) {
	now := privateNow()
	a := principal(t, "tenant", "account-a")
	b := principal(t, "tenant", "account-b")
	refA, refB := peerRef(t, "a-alias"), peerRef(t, "b-alias")
	pa, e1 := channel.NewPrivateParticipant(a.Tenant, a.Subject.String())
	pb, e2 := channel.NewPrivateParticipant(b.Tenant, b.Subject.String())
	pair, e3 := channel.NewPrivatePair(pa, pb)
	if err := errors.Join(e1, e2, e3); err != nil {
		t.Fatal(err)
	}
	expectedPeer := map[moderation.Principal]moderation.Principal{a: b, b: a}
	overlay := makeOverlay(t, makeMemRepo(t), func() time.Time { return now })
	allow := map[moderation.Principal]bool{a: true, b: true}
	checks := map[moderation.Principal]int{}
	directory := directoryFunc(func(_ context.Context, lookup Lookup) (PeerBinding, error) {
		if lookup.Tenant != a.Tenant {
			return PeerBinding{}, ErrNoPeer
		}
		switch lookup.Peer {
		case refA:
			return PeerBinding{Lookup: lookup, Peer: a, Age: fresh(now)}, nil
		case refB:
			return PeerBinding{Lookup: lookup, Peer: b, Age: fresh(now)}, nil
		default:
			return PeerBinding{}, ErrNoPeer
		}
	})
	authority := authorityFunc(func(_ context.Context, g GrantRequest) (Grant, error) {
		checks[g.Actor]++
		if peer, known := expectedPeer[g.Actor]; !known || g.Peer != peer || g.Pair != pair || g.Action != moderation.History {
			t.Fatal("authority did not receive the exact directional history tuple and canonical pair")
		}
		return Grant{Request: g, Allowed: allow[g.Actor], Age: fresh(now)}, nil
	})
	policy := createPolicy(t, directory, authority, overlay, func() time.Time { return now })
	change := func(actor, peer moderation.Principal, c moderation.Change, before uint64) {
		t.Helper()
		rev, err := overlay.Apply(t.Context(), actor, peer, moderation.Mutation{Change: c, ExpectedRevision: before})
		if err != nil || rev != before+1 {
			t.Fatalf("owned moderation transition failed: %d %v", rev, err)
		}
	}
	permit := func(actor moderation.Principal, peer PeerReference) {
		t.Helper()
		got, err := policy.Check(t.Context(), verified(actor), peer, moderation.History)
		if err != nil || got.Scope().Actor != actor || got.Scope().Peer != expectedPeer[actor] ||
			got.Scope().Pair != pair || got.Scope().Action != moderation.History {
			t.Fatalf("fresh independent history decision: %v", err)
		}
	}
	concealBoth := func() {
		t.Helper()
		requireError(t, policy, verified(a), refB, moderation.History, ErrConcealed)
		requireError(t, policy, verified(b), refA, moderation.History, ErrConcealed)
	}
	permit(a, refB)
	permit(b, refA)
	change(a, b, moderation.Block, 0)
	change(b, a, moderation.Block, 0)
	concealBoth()
	change(a, b, moderation.Unblock, 1)
	concealBoth()
	change(b, a, moderation.Unblock, 1)

	// Unblocking only clears moderation; it never restores other policy authority.
	// 解除拉黑仅清除审核限制，不恢复其他权限来源。
	allow[a] = false
	requireError(t, policy, verified(a), refB, moderation.History, ErrDenied)
	permit(b, refA)
	allow[a] = true
	permit(a, refB)

	// A late replay of unblock cannot undo a subsequent block in either direction.
	// 迟到的解除拉黑重放不能消除后续拉黑。
	change(a, b, moderation.Block, 2)
	if _, err := overlay.Apply(t.Context(), a, b, moderation.Mutation{Change: moderation.Unblock, ExpectedRevision: 1}); !errors.Is(err, moderation.ErrConflict) {
		t.Fatalf("late unblock was not rejected: %v", err)
	}
	concealBoth()
	if checks[a] != 6 || checks[b] != 5 {
		t.Fatalf("history policy checks reused or skipped: %d %d", checks[a], checks[b])
	}
}
