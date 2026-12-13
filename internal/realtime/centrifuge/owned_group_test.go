package centrifuge

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestOwnedGroupRemovalIsMonotonicAndBounded(t *testing.T) {
	route, _ := channel.ParseWorldRoutingKey(channel.KindGuild, "owned-tenant", "world", "group")
	authorize := func(context.Context, identity.ProtectedActor, channel.RoutingKey) error { return nil }
	if _, err := NewOwnedGroup(route, authorize, 6*time.Second); err == nil {
		t.Fatal("unbounded owned group lease accepted")
	}
	if _, err := NewOwnedGroup(route, nil, time.Second); err == nil {
		t.Fatal("implicit group authorization accepted")
	}
	group, err := NewOwnedGroup(route, authorize, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	actor := func(raw string) identity.ProtectedActor {
		user, _ := identity.ParseUserID(raw)
		return identity.ProtectedActor{Tenant: route.Scope().Tenant(), World: route.Scope().World(), Account: user}
	}
	now := time.Now()
	own, other := actor("one"), actor("other")
	proof := &ownedGroupProof{actor: own, until: now.Add(time.Second)}
	control := &ownedGroupProof{actor: other, until: now.Add(time.Second)}
	foreign := own
	foreign.Tenant, _ = channel.ParseTenantID("other-tenant")
	if group.allows(nil, now) || !group.allows(proof, now) || group.allows(proof, proof.until) || group.fenceRemoval(foreign) {
		t.Fatal("the owned group accepted mismatched or expired state")
	}
	if !group.fenceRemoval(own) || !group.fenceRemoval(own) || group.allows(proof, now) || !group.allows(control, now) {
		t.Fatal("removal was not monotonic and isolated to the affected actor")
	}
	for i := 1; i < ownedGroupMaxActors; i++ {
		if !group.fenceRemoval(actor(fmt.Sprintf("member-%d", i))) {
			t.Fatal("the bounded owned group closed prematurely")
		}
	}
	if group.fenceRemoval(actor("overflow")) || group.allows(control, now) {
		t.Fatal("an exceeded tombstone bound did not fail closed")
	}
}

func TestOwnedGroupRecheckIgnoresReplacedActorAndNeverRenews(t *testing.T) {
	route, _ := channel.ParseWorldRoutingKey(channel.KindGuild, "owned-tenant", "world", "group")
	account, _ := identity.ParseUserID("player")
	actor := identity.ProtectedActor{Tenant: route.Scope().Tenant(), World: route.Scope().World(), Account: account, Generation: 1}
	oldAnswer := make(chan struct{})
	release := make(chan struct{})
	var unavailable atomic.Bool
	group, err := NewOwnedGroup(route, func(ctx context.Context, got identity.ProtectedActor, _ channel.RoutingKey) error {
		if got.Generation == 1 {
			close(oldAnswer)
			select {
			case <-release:
				return identity.ErrUnauthenticated
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if unavailable.Load() {
			return identity.ErrUnavailable
		}
		return nil
	}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	group.watched[account] = ownedGroupProof{actor: actor, until: now.Add(time.Second)}
	done := make(chan struct{})
	go func() { group.checkWatched(t.Context(), now); close(done) }()
	<-oldAnswer
	actor.Generation++
	newProof := ownedGroupProof{actor: actor, until: now.Add(time.Second)}
	group.mu.Lock()
	group.watched[account] = newProof
	group.mu.Unlock()
	close(release)
	<-done
	if group.ObservedRemovals() != 0 || !group.deliver(&newProof, now) {
		t.Fatal("older observed actor denial closed a fresh local actor")
	}
	unavailable.Store(true)
	group.checkWatched(t.Context(), now)
	unavailable.Store(false)
	group.checkWatched(t.Context(), now)
	if group.ObservedRemovals() != 0 || group.deliver(&newProof, newProof.until) || group.watched[account].until != newProof.until {
		t.Fatal("an authority outage or successful recheck extended a proof")
	}
}
