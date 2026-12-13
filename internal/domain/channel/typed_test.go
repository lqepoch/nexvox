package channel

import (
	"errors"
	"testing"
)

func TestTypedWorldAndTradeKeepExactIdentity(t *testing.T) {
	tenant, _ := ParseTenantID("tenant-a")
	foreign, _ := ParseTenantID("tenant-b")
	world, _ := ParseWorldID("world-a")
	otherWorld, _ := ParseWorldID("world-b")
	alias, _ := ParseChannelID("trade")
	mixedCase, _ := ParseChannelID("Trade")
	scope, _ := NewWorldScope(tenant, world)
	foreignScope, _ := NewWorldScope(foreign, world)
	otherScope, _ := NewWorldScope(tenant, otherWorld)
	set := make(map[RoutingKey]struct{})
	for _, in := range []struct {
		kind  ChannelKind
		scope ChannelScope
		id    ChannelID
	}{
		{KindWorld, scope, alias},
		{KindTrade, scope, alias},
		{KindParty, scope, alias},
		{KindRaid, scope, alias},
		{KindParty, foreignScope, alias},
		{KindRaid, otherScope, alias},
		{KindTrade, foreignScope, alias},
		{KindTrade, otherScope, alias},
		{KindTrade, scope, mixedCase},
	} {
		key, ok := NewRoutingKey(in.kind, in.scope, in.id)
		if !ok || !key.Valid() || key.Kind() != in.kind || key.Scope() != in.scope || key.ID() != in.id {
			t.Fatalf("exact key did not round-trip: %v", in)
		}
		if _, exists := set[key]; exists {
			t.Fatalf("collision: %v", in)
		}
		set[key] = struct{}{}
	}
	if scope.Tenant() != tenant || scope.World() != world {
		t.Fatal("world scope did not preserve tenant and world")
	}
	legacy, err := NewWorldChannelKey(tenant, world, alias)
	if err != nil || !legacy.Valid() || legacy.Channel() != alias {
		t.Fatal("legacy world key changed")
	}
	if guild, ok := NewGuildDefinition(legacy, 1); !ok || guild == (GuildDefinition{}) {
		t.Fatal("legacy guild definition changed")
	}
}

func TestTypedChannelFailsClosedOnUnknownOrMissingValues(t *testing.T) {
	tenant, _ := ParseTenantID("tenant")
	world, _ := ParseWorldID("world")
	id, _ := ParseChannelID("general")
	if scope, ok := NewWorldScope(tenant, WorldID{}); ok || scope.Valid() {
		t.Fatal("missing world accepted")
	}
	if scope, ok := NewWorldScope(TenantID{}, world); ok || scope.Valid() {
		t.Fatal("missing tenant accepted")
	}
	scope, _ := NewWorldScope(tenant, world)
	for _, input := range []struct {
		kind  ChannelKind
		scope ChannelScope
		id    ChannelID
	}{
		{0, scope, id}, {255, scope, id}, {KindWorld, ChannelScope{}, id}, {KindTrade, scope, ChannelID{}},
	} {
		got, ok := NewRoutingKey(input.kind, input.scope, input.id)
		if ok || got.Valid() || got != (RoutingKey{}) {
			t.Fatalf("uninitialized/unknown identity accepted: %v", input)
		}
	}
	key, _ := NewRoutingKey(KindTrade, scope, id)
	for _, state := range []ChannelLifecycle{ChannelActive, ChannelArchived} {
		d, ok := NewChannelDefinition(key, 42, state)
		if !ok || d.Key() != key || d.Revision() != 42 || d.Lifecycle() != state {
			t.Fatalf("definition did not preserve exact lifecycle %d", state)
		}
	}
	for _, input := range []struct {
		key      RoutingKey
		revision uint64
		state    ChannelLifecycle
	}{
		{RoutingKey{}, 1, ChannelActive}, {key, 0, ChannelActive}, {key, 1, 0}, {key, 1, 255},
	} {
		got, ok := NewChannelDefinition(input.key, input.revision, input.state)
		if ok || got != (ChannelDefinition{}) {
			t.Fatalf("invalid definition accepted: %v", input)
		}
	}
}

func TestLocationRouteKindsAreDistinctAndAppended(t *testing.T) {
	tenant, _ := ParseTenantID("tenant")
	world, _ := ParseWorldID("world")
	id, _ := ParseChannelID("same")
	scope, _ := NewWorldScope(tenant, world)
	for i, kind := range []ChannelKind{KindWorld, KindTrade, KindAlliance, KindGuild, KindParty, KindRaid, KindMap, KindProximity, KindSystem} {
		key, ok := NewRoutingKey(kind, scope, id)
		if !ok || !key.Valid() || key.Kind() != kind || kind != ChannelKind(i+1) {
			t.Fatalf("invalid or renumbered kind %v", kind)
		}
	}
}

func TestParseWorldRoutingKeyExactComponents(t *testing.T) {
	seen := make(map[RoutingKey]bool)
	for _, kind := range []ChannelKind{KindTrade, KindSystem} {
		for _, alias := range []string{"general", "General"} {
			key, err := ParseWorldRoutingKey(kind, "Tenant-A", "World-A", alias)
			if err != nil || key.Kind() != kind || key.Scope().Tenant().String() != "Tenant-A" ||
				key.Scope().World().String() != "World-A" || key.ID().String() != alias || seen[key] {
				t.Fatalf("exact tuple did not survive: kind=%v alias=%q error=%v", kind, alias, err)
			}
			seen[key] = true
		}
	}
	for _, bad := range []struct {
		kind              ChannelKind
		tenant, world, id string
	}{
		{0, "tenant", "world", "general"},
		{255, "tenant", "world", "general"},
		{KindTrade, "", "world", "general"},
		{KindTrade, "tenant:foreign", "world", "general"},
		{KindTrade, "tenant", "world/foreign", "general"},
		{KindSystem, "tenant", "world", "general:extra"},
		{KindSystem, "tenant", "world", " general"},
	} {
		if key, err := ParseWorldRoutingKey(bad.kind, bad.tenant, bad.world, bad.id); key != (RoutingKey{}) || !errors.Is(err, ErrInvalidID) {
			t.Fatalf("invalid tuple accepted: %+v", bad)
		}
	}
}

func TestChannelKindAuthorityIDsRemainStable(t *testing.T) {
	expected := [...]ChannelKind{KindWorld, KindTrade, KindAlliance, KindGuild, KindParty, KindRaid, KindMap, KindProximity, KindSystem}
	for i, kind := range expected {
		if kind != ChannelKind(i+1) || !kind.Valid() {
			t.Fatal("typed channel authority ID was renumbered")
		}
	}
}
