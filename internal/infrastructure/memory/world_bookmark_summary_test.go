package memory

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

func TestWorldBookmarkSummaryBoundsAndExpiry(t *testing.T) {
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	routeFor := func(name string) channel.WorldChannelKey {
		id, _ := channel.ParseChannelID(name)
		route, _ := channel.NewWorldChannelKey(tenant, world, id)
		return route
	}
	route := routeFor("current")
	var clock atomic.Int64
	at := time.Unix(1001, 0).UTC()
	clock.Store(at.UnixNano())
	r, err := NewRepository(Config{MaxRecords: WorldBookmarkSummaryMaxRows, MaxAttempts: 2, Now: func() time.Time { return time.Unix(0, clock.Load()).UTC() }})
	if err != nil {
		t.Fatal(err)
	}
	actor := history.Actor{Tenant: tenant, Subject: "viewer"}
	expiry := at.Add(time.Minute)
	own, err := r.NewWorldBookmark(WorldBookmarkGrant{Route: route, Actor: actor, Expires: expiry})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	add := func(i int, scope channel.WorldChannelKey, stamp time.Time) message.ID {
		t.Helper()
		id, _ := message.ParseID(fmt.Sprintf("accepted-%03d", i))
		row, err := message.NewEnvelope(id, "do not count bodies", stamp)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.Append(ctx, scope, "publisher", id.String(), row); err != nil {
			t.Fatal(err)
		}
		return id
	}
	for i := range worldBookmarkSummaryCap + 1 {
		add(i, route, at)
	}
	add(100, routeFor("other"), at)
	add(101, route, at.Add(time.Second))
	count, more, err := own.Summary(ctx, actor, route)
	if count != worldBookmarkSummaryCap || !more || err != nil {
		t.Fatal("summary cap mismatch", count, more, err)
	}
	anchor, _ := message.ParseID("accepted-031")
	if _, err := own.Advance(ctx, actor, route, anchor); err != nil {
		t.Fatal(err)
	}
	if count, more, err := own.Summary(ctx, actor, route); count != 1 || more || err != nil {
		t.Fatal("above-mark summary includes wrong scope, future or older order", count, more, err)
	}
	if count, more, err := own.Summary(ctx, history.Actor{Tenant: tenant, Subject: "publisher"}, route); count != 0 || more || err != history.ErrNotFound {
		t.Fatal("unauthorized reader got summary", err)
	}
	clock.Store(expiry.UnixNano())
	if count, more, err := own.Summary(ctx, actor, route); count != 0 || more || err != history.ErrNotFound {
		t.Fatal("expiry leaked summary", err)
	}
}
