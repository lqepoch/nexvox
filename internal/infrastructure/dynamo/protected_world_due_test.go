package dynamo

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func TestProtectedWorldDueMarkerScopeAndOrdering(t *testing.T) {
	route := func(tenant, world, room string) channel.WorldChannelKey {
		t.Helper()
		ti, _ := channel.ParseTenantID(tenant)
		wo, _ := channel.ParseWorldID(world)
		ch, _ := channel.ParseChannelID(room)
		r, err := channel.NewWorldChannelKey(ti, wo, ch)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	r := route("tenant", "world", "room")
	id, _ := message.ParseID("server-owned")
	from := time.Unix(1785758410, 3).UTC()
	marker, err := protectedWorldDueMarker(r, id, from, 1)
	if err != nil {
		t.Fatal(err)
	}
	pk, sk := getString(marker, "pk"), getString(marker, "sk")
	if !strings.HasPrefix(pk, "TENANT#tenant#PROTECTED-DUE#1#") || pk == duePK(dueLane{config: dueConfig{tenant: r.Tenant(), version: 1, shards: 16}}) ||
		sk != "1785758410000000003#server-owned" || len(marker) != 5 {
		t.Fatal("protected due row failed its stable namespace and content contract")
	}
	later, err := protectedWorldDueMarker(r, id, from.Add(time.Nanosecond), 2)
	if err != nil || getString(later, "pk") != pk || getString(later, "sk") <= sk {
		t.Fatal("protected lane changes with timestamp or does not preserve order")
	}
	for _, other := range []channel.WorldChannelKey{
		route("other-tenant", "world", "room"), route("tenant", "other-world", "room"), route("tenant", "world", "other-room"),
	} {
		otherMarker, err := protectedWorldDueMarker(other, id, from, 1)
		if err != nil || getString(otherMarker, "pk") == pk {
			t.Fatal("protected marker crossed a route boundary")
		}
	}
	for _, invalid := range []time.Time{time.Time{}, time.Unix(-1, 0), time.Unix(1<<40, 0)} {
		if row, err := protectedWorldDueMarker(r, id, invalid, 1); !errors.Is(err, ErrInvalid) || row != nil {
			t.Fatal("protected marker accepted an out-of-range timestamp")
		}
	}
}
