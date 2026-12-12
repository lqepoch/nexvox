package memory

import (
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/outbox"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

type otherAdapterClaim struct{ snapshot outbox.Publication }

func (c otherAdapterClaim) PublicationFor(channel.TenantID, string) (outbox.Publication, bool) {
	return c.snapshot, true
}

func TestDispatchPortPreservesOwnershipAndLeaseCurrency(t *testing.T) {
	repo, now := fixture(t, 4, 4)
	foreign, _ := fixture(t, 4, 4)
	scope := route(t, "tenant", "world", "room")
	otherTenant := route(t, "other-tenant", "world", "room")
	e := envelope(t, "stable", "payload", *now)
	mustAppend(t, repo, scope, "actor", "once", e)
	mustAppend(t, foreign, scope, "actor", "once", e)
	mustAppend(t, repo, otherTenant, "actor", "once", e)
	ctx := t.Context()
	a, b := repo.DispatchOutbox(), foreign.DispatchOutbox()

	if batch, err := a.ClaimDue(ctx, scope.Tenant(), "worker", maxBatch+1, time.Second); err != ErrInvalid || len(batch) != 0 {
		t.Fatal("application bridge accepted an oversized claim")
	}
	one := func(t *testing.T, store outbox.Store, limit int) outbox.Claim {
		t.Helper()
		batch, err := store.ClaimDue(ctx, scope.Tenant(), "worker", limit, time.Second)
		if err != nil || len(batch) != 1 {
			t.Fatalf("expected one tenant-scoped claim: count=%d, %v", len(batch), err)
		}
		return batch[0]
	}
	first, other := one(t, a, maxBatch), one(t, b, 1)
	snapshot, ok := first.PublicationFor(scope.Tenant(), "worker")
	if !ok || snapshot != (outbox.Publication{Route: scope, Envelope: e, ExpiresAt: now.Add(time.Second)}) {
		t.Fatal("projection changed exact route, envelope, or expiry")
	}
	if _, ok := first.PublicationFor(otherTenant.Tenant(), "worker"); ok {
		t.Fatal("projection authorized another tenant")
	}
	if _, ok := first.PublicationFor(scope.Tenant(), "different-worker"); ok {
		t.Fatal("projection authorized another worker")
	}
	for _, invalid := range []outbox.Claim{other, otherAdapterClaim{snapshot}, nil} {
		wantError(t, a.Acknowledge(ctx, invalid), ErrLeaseLost)
		wantError(t, a.Retry(ctx, invalid, time.Second), ErrLeaseLost)
	}

	*now = now.Add(time.Second)
	wantError(t, a.Acknowledge(ctx, first), ErrLeaseLost)
	second := one(t, a, 1)
	if _, ok := first.PublicationFor(scope.Tenant(), "worker"); !ok {
		t.Fatal("snapshot unexpectedly became a lease currency check")
	}
	wantError(t, a.Acknowledge(ctx, first), ErrLeaseLost)
	wantError(t, a.Retry(ctx, first, time.Second), ErrLeaseLost)

	// Repeated successful acknowledgment of the same current claim is idempotent.
	// 对同一个当前认领重复确认成功，结果保持幂等。
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { results <- a.Acknowledge(ctx, second) })
	}
	wg.Wait()
	close(results)
	for err := range results {
		wantError(t, err, nil)
	}
	wantError(t, a.Retry(ctx, second, time.Second), ErrLeaseLost)
	wantError(t, b.Acknowledge(ctx, other), nil)
}
