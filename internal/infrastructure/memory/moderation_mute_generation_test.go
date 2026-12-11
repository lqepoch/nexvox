package memory

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/service/moderation"
)

type holdNextModerationCAS struct {
	moderation.Repository
	held    atomic.Bool
	entered chan struct{}
	resume  chan struct{}
}

func (h *holdNextModerationCAS) CompareAndSwap(ctx context.Context, revision uint64, next moderation.Snapshot) error {
	if h.held.CompareAndSwap(false, true) {
		close(h.entered)
		select {
		case <-h.resume:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return h.Repository.CompareAndSwap(ctx, revision, next)
}

func TestExpiredMuteStaleUnmuteCannotOverwriteRenewedOwnerEdge(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	repo := modRepo(t, 2)
	now := time.Unix(1800000000, 0).UTC()
	base := modService(t, repo, func() time.Time { return now })
	alice, bob := modPrincipal(t, "tenant-a", "alice"), modPrincipal(t, "tenant-a", "bob")
	otherAlice, otherBob := modPrincipal(t, "tenant-b", "alice"), modPrincipal(t, "tenant-b", "bob")
	pair := modKey(t, repo, alice, bob)
	until := now.Add(time.Minute)
	applyModeration(t, base, bob, alice, moderation.Mutation{Change: moderation.Mute, Until: until}, 1)
	now = until
	expectModeration(t, base, alice, bob, moderation.Send, moderation.Permit)
	// Expiry changes the policy decision, not the retained owner's revision.
	// 到期改变策略判断，而不会重置保留的所有者版本。
	if expired, err := repo.Load(ctx, pair); err != nil || expired.Revision != 1 || expired.Second.Revision != 1 {
		t.Fatalf("expiry discarded owner revision: %v", err)
	}
	gate := &holdNextModerationCAS{Repository: repo, entered: make(chan struct{}), resume: make(chan struct{})}
	delayed := modService(t, gate, func() time.Time { return now })
	type result struct {
		revision uint64
		err      error
	}
	done := make(chan result, 1)
	go func() {
		rev, err := delayed.Apply(ctx, bob, alice, moderation.Mutation{Change: moderation.Unmute, ExpectedRevision: 1})
		done <- result{rev, err}
	}()
	select {
	case <-gate.entered:
	case <-ctx.Done():
		t.Fatal("the original unmute did not reach the CAS boundary")
	}
	newUntil := now.Add(2 * time.Minute)
	applyModeration(t, base, bob, alice, moderation.Mutation{Change: moderation.Mute, ExpectedRevision: 1, Until: newUntil}, 2)
	// Alice's independent edge revision starts at zero, not Bob's new revision.
	// Alice 的独立关系版本从零开始，不继承 Bob 的新版本。
	applyModeration(t, base, alice, bob, moderation.Mutation{Change: moderation.Unmute}, 1)
	close(gate.resume)
	select {
	case got := <-done:
		if got.revision != 0 || !errors.Is(got.err, moderation.ErrConflict) {
			t.Fatalf("stale unmute disclosed or cleared new revision: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("stale unmute did not settle")
	}
	current, err := repo.Load(ctx, pair)
	if err != nil || current.Revision != 3 || current.First.Revision != 1 || !current.First.MutedUntil.IsZero() ||
		current.Second.Revision != 2 || !current.Second.MutedUntil.Equal(newUntil) {
		t.Fatalf("stale or opposite actor altered renewed owner edge: %v", err)
	}
	expectModeration(t, base, alice, bob, moderation.Send, moderation.Deny)
	expectModeration(t, base, bob, alice, moderation.Send, moderation.Permit)
	expectModeration(t, base, alice, bob, moderation.History, moderation.Permit)
	expectModeration(t, base, otherAlice, otherBob, moderation.Send, moderation.Permit)
}
