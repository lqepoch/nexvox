package memory

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

func TestWorldBookmarkSameOwnerOrderingAndAuthority(t *testing.T) {
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	route := func(name string) channel.WorldChannelKey {
		id, _ := channel.ParseChannelID(name)
		key, _ := channel.NewWorldChannelKey(tenant, world, id)
		return key
	}
	scope, alternate := route("current"), route("alternate")
	var clock atomic.Int64
	stamp := time.Unix(12345, 0).UTC()
	clock.Store(stamp.UnixNano())
	r, err := NewRepository(Config{MaxRecords: 8, MaxAttempts: 2, Now: func() time.Time { return time.Unix(0, clock.Load()).UTC() }})
	if err != nil {
		t.Fatal(err)
	}
	expires := stamp.Add(time.Minute)
	actor := history.Actor{Tenant: tenant, Subject: "viewer"}
	grant := WorldBookmarkGrant{Route: scope, Actor: actor, Expires: expires}
	own, err := r.NewWorldBookmark(grant)
	if err != nil {
		t.Fatal(err)
	}
	if other, err := r.NewWorldBookmark(grant); other != nil || err != ErrConflict {
		t.Fatal("duplicate owner registered")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ids := map[string]message.ID{}
	for _, item := range []struct {
		name string
		key  channel.WorldChannelKey
		at   time.Time
	}{
		{"aa", scope, stamp}, {"zz", scope, stamp}, {"future", scope, stamp.Add(time.Second)}, {"alternate", alternate, stamp},
	} {
		id, _ := message.ParseID(item.name)
		ids[item.name] = id
		e, err := message.NewEnvelope(id, "not returned", item.at)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.Append(ctx, item.key, "writer", item.name, e); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := own.Read(ctx, actor, scope); got != (history.Anchor{}) || err != nil {
		t.Fatal("initial bookmark not empty")
	}
	for _, x := range []struct {
		actor history.Actor
		key   channel.WorldChannelKey
		id    message.ID
	}{
		{actor, scope, ids["future"]}, {actor, scope, ids["alternate"]}, {actor, scope, message.ID{}},
		{history.Actor{Tenant: tenant, Subject: "other"}, scope, ids["aa"]}, {actor, alternate, ids["alternate"]},
	} {
		if got, err := own.Advance(ctx, x.actor, x.key, x.id); got != (history.Anchor{}) || err != history.ErrNotFound {
			t.Fatal("nonvisible anchor accepted", err)
		}
	}
	var wg sync.WaitGroup
	for _, id := range []message.ID{ids["zz"], ids["aa"]} {
		wg.Go(func() {
			if _, err := own.Advance(ctx, actor, scope, id); err != nil {
				t.Error("competing valid update", err)
			}
		})
	}
	wg.Wait()
	if got, err := own.Advance(ctx, actor, scope, ids["aa"]); got.ID != ids["zz"] || got.AcceptedAt != stamp || err != nil {
		t.Fatal("tie ordering or replay did not converge", err)
	}
	clock.Store(expires.UnixNano())
	if got, err := own.Read(ctx, actor, scope); got != (history.Anchor{}) || err != history.ErrNotFound {
		t.Fatal("expiry disclosed old bookmark", err)
	}
	clock.Add(-1)
	if got, err := own.Read(ctx, actor, scope); got != (history.Anchor{}) || err != history.ErrUnavailable {
		t.Fatal("rollback revived expired authority", err)
	}
	dead, stop := context.WithCancel(ctx)
	stop()
	if _, err := own.Advance(dead, actor, scope, ids["aa"]); err != history.ErrUnavailable {
		t.Fatal("canceled update not rejected", err)
	}
}
