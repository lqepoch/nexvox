package centrifuge

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func TestOwnedRecoveryFloorBindsExactSessionAndUninterruptedViewer(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	tenant, _ := channel.ParseTenantID("recovery")
	world, _ := channel.ParseWorldID("world")
	room, _ := channel.ParseChannelID("world-room")
	route, _ := channel.NewWorldChannelKey(tenant, world, room)
	account, _ := identity.ParseUserID("recovery-account")
	character, _ := message.ParseID("character")
	issuer, _ := message.ParseID("issuer")
	aud, _ := message.ParseID("audience")
	until := time.Now().Add(time.Minute)
	actor := identity.ProtectedActor{Tenant: tenant, Account: account, Character: character, World: world, Generation: 4, Revision: 7}
	auth := ownedAudienceAccount(func(context.Context, string) (identity.Authenticated, error) {
		return identity.Authenticated{Tenant: tenant, User: account, ExpiresAt: until}, nil
	})
	sessions, err := identity.NewProtectedSessions(auth,
		&ownedAudienceIdentity{binding: identity.SessionBinding{Actor: actor, Active: true, ValidUntil: until}},
		identity.SessionConfig{Tenant: tenant, Issuer: issuer, Audience: aud, Lifetime: 30 * time.Second, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	bind := func() (identity.SessionBearer, identity.SessionReference) {
		t.Helper()
		bearer, _, err := sessions.Exchange(ctx, "owned", character)
		if err != nil {
			t.Fatal(err)
		}
		ref, err := sessions.Bind(ctx, bearer.Reveal())
		if err != nil {
			t.Fatal(err)
		}
		return bearer, ref
	}
	bearer, ref := bind()
	again, err := sessions.Bind(ctx, bearer.Reveal())
	if err != nil {
		t.Fatal(err)
	}
	_, distinct := bind()
	var available atomic.Bool
	available.Store(true)
	authority, err := worldruntime.StartAudience(ctx, route, func(context.Context, channel.WorldChannelKey) (worldruntime.AudienceObservation, error) {
		if !available.Load() {
			return worldruntime.AudienceObservation{}, errors.New("owned provider unavailable")
		}
		return worldruntime.AudienceObservation{Revision: 3, Enabled: true, Started: time.Now()}, nil
	}, worldruntime.AudienceConfig{Refresh: 100 * time.Millisecond, Timeout: 200 * time.Millisecond, Lease: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	wait := func(revision uint64) worldruntime.AudienceContinuity {
		t.Helper()
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for {
			if got := authority.Continuity(route); got.Revision() == revision {
				return got
			}
			select {
			case <-tick.C:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	window := wait(3)
	registry, err := newOwnedWorldRecoveryFloors(authority, route)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	pos := upstream.StreamPosition{Epoch: "owned-epoch", Offset: 19}
	token, err := registry.mint(ref, window, pos, now)
	topic, _ := worldruntime.AudienceTopic(route, 3)
	if err != nil || token == "" || topic == "" {
		t.Fatal("could not mint a bounded owned floor", err)
	}
	check := func(reference identity.SessionReference, raw, channel string, position upstream.StreamPosition, at time.Time, allowed bool) {
		t.Helper()
		_, err := registry.inspect(raw, reference, channel, position, at)
		if (err == nil) != allowed {
			t.Fatalf("recovery admission allowed=%v, wanted %v", err == nil, allowed)
		}
	}
	check(again, token, topic, pos, now, true)
	check(again, token, topic, upstream.StreamPosition{Epoch: pos.Epoch, Offset: 41}, now, true)
	check(distinct, token, topic, pos, now, false)
	check(again, token, topic, upstream.StreamPosition{Epoch: pos.Epoch, Offset: 18}, now, false)
	check(again, token, topic, upstream.StreamPosition{Epoch: "other-epoch", Offset: 40}, now, false)
	check(again, token, "world:somewhere-else", pos, now, false)
	check(again, token, topic, pos, now.Add(worldRecoveryFloorTTL), false)
	available.Store(false)
	wait(0)
	check(again, token, topic, pos, time.Now(), false)
	available.Store(true)
	reopened := wait(3)
	if reopened == window {
		t.Fatal("the same database revision revived a lost local observation witness")
	}
	check(again, token, topic, pos, time.Now(), false)
	if fresh, err := registry.mint(again, reopened, pos, time.Now()); err != nil || fresh == token {
		t.Fatal("new audience observation did not require a newly issued floor", err)
	}
}
