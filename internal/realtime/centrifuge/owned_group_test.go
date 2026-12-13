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
	version := channel.GroupMembershipVersion{Definition: 1, Member: 2}
	observe := func(context.Context, identity.ProtectedActor, channel.RoutingKey) (channel.GroupMembershipVersion, error) {
		return version, nil
	}
	if _, err := NewOwnedGroup(route, observe, 6*time.Second); err == nil {
		t.Fatal("unbounded owned group lease accepted")
	}
	if _, err := NewOwnedGroup(route, nil, time.Second); err == nil {
		t.Fatal("implicit group authorization accepted")
	}
	group, err := NewOwnedGroup(route, observe, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	actor := func(raw string) identity.ProtectedActor {
		user, _ := identity.ParseUserID(raw)
		return identity.ProtectedActor{Tenant: route.Scope().Tenant(), World: route.Scope().World(), Account: user}
	}
	now := time.Now()
	own, other := actor("one"), actor("other")
	proof := &ownedGroupProof{actor: own, version: version, until: now.Add(time.Second)}
	control := &ownedGroupProof{actor: other, version: version, until: now.Add(time.Second)}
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
	version := channel.GroupMembershipVersion{Definition: 2, Member: 4}
	group, err := NewOwnedGroup(route, func(ctx context.Context, got identity.ProtectedActor, _ channel.RoutingKey) (channel.GroupMembershipVersion, error) {
		if got.Generation == 1 {
			close(oldAnswer)
			select {
			case <-release:
				return channel.GroupMembershipVersion{}, identity.ErrUnauthenticated
			case <-ctx.Done():
				return channel.GroupMembershipVersion{}, ctx.Err()
			}
		}
		if unavailable.Load() {
			return channel.GroupMembershipVersion{}, identity.ErrUnavailable
		}
		return version, nil
	}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	group.watched[ownedGroupSubject{group.route, account}] = ownedGroupProof{actor: actor, version: version, until: now.Add(time.Second)}
	done := make(chan struct{})
	go func() { group.checkWatched(t.Context(), now); close(done) }()
	<-oldAnswer
	actor.Generation++
	newProof := ownedGroupProof{actor: actor, version: version, until: now.Add(time.Second)}
	group.mu.Lock()
	group.watched[ownedGroupSubject{group.route, account}] = newProof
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
	if group.ObservedRemovals() != 0 || group.deliver(&newProof, newProof.until) || group.watched[ownedGroupSubject{group.route, account}].until != newProof.until {
		t.Fatal("an authority outage or successful recheck extended a proof")
	}
}

func TestOwnedGroupFencesOnDifferentPositiveMembershipVersion(t *testing.T) {
	route, _ := channel.ParseWorldRoutingKey(channel.KindGuild, "owned-tenant", "world", "group")
	account, _ := identity.ParseUserID("current")
	actor := identity.ProtectedActor{Tenant: route.Scope().Tenant(), World: route.Scope().World(), Account: account}
	old := channel.GroupMembershipVersion{Definition: 2, Member: 4}
	latest := channel.GroupMembershipVersion{Definition: 3, Member: 6}
	g, err := NewOwnedGroup(route, func(context.Context, identity.ProtectedActor, channel.RoutingKey) (channel.GroupMembershipVersion, error) {
		return latest, nil
	}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	p := ownedGroupProof{actor: actor, version: old, until: now.Add(time.Second)}
	g.watched[ownedGroupSubject{g.route, account}] = p
	if !g.deliver(&p, now) {
		t.Fatal("expected exact initial member")
	}
	g.checkWatched(t.Context(), now)
	if g.deliver(&p, time.Now()) || g.ObservedRemovals() != 1 {
		t.Fatal("a new positive membership retained the stale original subscription")
	}
	p.version = latest
	if g.watch(t.Context(), &p) {
		t.Fatal("the non-renewing fixture reopened an observed fence")
	}
}

func TestOwnedGroupRenewalCannotReopenAnExpiredOrRotatedWatch(t *testing.T) {
	route, _ := channel.ParseWorldRoutingKey(channel.KindGuild, "owned-tenant", "world", "group")
	account, _ := identity.ParseUserID("renew-player")
	actor := identity.ProtectedActor{Tenant: route.Scope().Tenant(), World: route.Scope().World(), Account: account}
	version := channel.GroupMembershipVersion{Definition: 1, Member: 2}
	var g *OwnedGroup
	var unavailable, expireDuringRead bool
	observe := func(context.Context, identity.ProtectedActor, channel.RoutingKey) (channel.GroupMembershipVersion, error) {
		if unavailable {
			return channel.GroupMembershipVersion{}, identity.ErrUnavailable
		}
		if expireDuringRead {
			g.mu.Lock()
			current := g.watched[ownedGroupSubject{g.route, account}]
			current.until = time.Now().Add(-time.Millisecond)
			g.watched[ownedGroupSubject{g.route, account}] = current
			g.mu.Unlock()
		}
		return version, nil
	}
	if bad, err := NewRenewingOwnedGroup(route, observe, time.Millisecond); bad != nil || err == nil {
		t.Fatal("an insufficient group renewal lease was accepted")
	}
	var err error
	g, err = NewRenewingOwnedGroup(route, observe, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	original := ownedGroupProof{actor: actor, version: version, until: now.Add(300 * time.Millisecond), sessionUntil: now.Add(500 * time.Millisecond), stamp: 1}
	g.watched[ownedGroupSubject{g.route, account}], g.lastStamp = original, 1
	unavailable = true
	g.checkWatched(t.Context(), now)
	if !g.watched[ownedGroupSubject{g.route, account}].until.Equal(original.until) {
		t.Fatal("an unavailable recheck advanced the authority lease")
	}
	unavailable = false
	g.checkWatched(t.Context(), now)
	if !g.watched[ownedGroupSubject{g.route, account}].until.Equal(original.sessionUntil) ||
		!g.deliver(&original, original.until) || g.deliver(&original, original.sessionUntil) {
		t.Fatal("unchanged authority did not extend only group freshness before the hard session expiry")
	}
	expireDuringRead = true
	g.checkWatched(t.Context(), now)
	if g.deliver(&original, time.Now()) {
		t.Fatal("a late result revived an expired group watch")
	}
	expireDuringRead = false
	parent, cancel := context.WithCancel(t.Context())
	defer cancel()
	rejoined := ownedGroupProof{actor: actor, version: version, until: time.Now().Add(time.Second), sessionUntil: time.Now().Add(time.Second)}
	if !g.watch(parent, &rejoined) || rejoined.stamp == original.stamp ||
		g.deliver(&original, time.Now()) || !g.deliver(&rejoined, time.Now()) {
		t.Fatal("the original subscription borrowed a later watch of the unchanged grant")
	}
}

func TestTimedEventGroupCutoffDoesNotFenceUnrelatedRoute(t *testing.T) {
	now := time.Now()
	cutoff := now.Add(500 * time.Millisecond)
	event, _ := channel.ParseWorldRoutingKey(channel.KindEvent, "owned-tenant", "world", "event-a")
	control, _ := channel.ParseWorldRoutingKey(channel.KindEvent, "owned-tenant", "world", "event-b")
	foreign, _ := channel.ParseWorldRoutingKey(channel.KindEvent, "foreign-tenant", "world", "event-a")
	account, _ := identity.ParseUserID("current")
	actor := identity.ProtectedActor{Tenant: event.Scope().Tenant(), World: event.Scope().World(), Account: account}
	eventVersion := channel.GroupMembershipVersion{Definition: 1, Member: 2, EventUntil: cutoff}
	controlVersion := channel.GroupMembershipVersion{Definition: 1, Member: 2, EventUntil: now.Add(time.Minute)}
	g, err := NewTimedEventGroups(event.Scope(), func(_ context.Context, _ identity.ProtectedActor, key channel.RoutingKey) (channel.GroupMembershipVersion, error) {
		if key == event {
			return eventVersion, nil
		}
		if key == control {
			return controlVersion, nil
		}
		return channel.GroupMembershipVersion{}, identity.ErrUnauthenticated
	}, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	eventTopic, _ := TimedEventTopic(event)
	foreignTopic, _ := TimedEventTopic(foreign)
	if got, ok := g.resolve(eventTopic); !ok || got != event || g.matches(foreignTopic) || g.matches("v1:ev:owned-tenant:world:event-a") {
		t.Fatal("timed event topic was not exact or isolated")
	}
	eventProof := ownedGroupProof{route: event, actor: actor, version: eventVersion, until: now.Add(200 * time.Millisecond), sessionUntil: now.Add(time.Second), hardUntil: cutoff, stamp: 1}
	controlProof := ownedGroupProof{route: control, actor: actor, version: controlVersion, until: now.Add(time.Second), sessionUntil: now.Add(time.Second), hardUntil: controlVersion.EventUntil, stamp: 2}
	ek, ck := g.proofSubject(&eventProof), g.proofSubject(&controlProof)
	g.watched[ek], g.watched[ck] = eventProof, controlProof
	g.checkWatched(t.Context(), now)
	if !g.watched[ek].until.Equal(cutoff) || !g.deliver(&eventProof, cutoff.Add(-time.Nanosecond)) ||
		g.deliver(&eventProof, cutoff) || !g.deliver(&controlProof, cutoff) {
		t.Fatal("renewal ignored the hard cutoff or fenced the unrelated route")
	}
	if g.deliver(&eventProof, cutoff.Add(-time.Nanosecond)) {
		t.Fatal("a wall-clock rollback revived the expired native subscription")
	}
	g.mu.Lock()
	g.fenceLocked(ek, cutoff)
	g.mu.Unlock()
	if !g.deliver(&controlProof, cutoff) {
		t.Fatal("one route's authoritative revocation closed an unrelated subscription")
	}
}
