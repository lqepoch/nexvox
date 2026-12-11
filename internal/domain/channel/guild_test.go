package channel

import "testing"

func TestGuildMembershipEligibility(t *testing.T) {
	route := func(t *testing.T, tenant, world, id string) WorldChannelKey {
		t.Helper()
		scope, e1 := ParseTenantID(tenant)
		realm, e2 := ParseWorldID(world)
		room, e3 := ParseChannelID(id)
		key, e4 := NewWorldChannelKey(scope, realm, room)
		if e1 != nil || e2 != nil || e3 != nil || e4 != nil {
			t.Fatalf("invalid fixture: %v %v %v %v", e1, e2, e3, e4)
		}
		return key
	}
	key := route(t, "tenant-a", "world-a", "opaque-A")
	guild, ok := NewGuildDefinition(key, 4)
	if !ok {
		t.Fatal("explicit opaque route rejected")
	}
	player, err := ParseGuildPlayerID("player-A")
	otherPlayer, errOther := ParseGuildPlayerID("player-B")
	if err != nil || errOther != nil {
		t.Fatalf("invalid fixture players: %v %v", err, errOther)
	}
	positive := GuildMembership{Route: key, Player: player, DefinitionRevision: 4, MembershipRevision: 8, Present: true}
	// A leave is a current tombstone. An older positive cannot substitute for it.
	// 退出留下当前墓碑；较旧的正向成员快照不能替代它。
	left := positive
	left.MembershipRevision, left.Present = 9, false
	for _, action := range []GuildAccess{GuildSubscribe, GuildPublish, GuildHistory, GuildRecover} {
		if !guild.MembershipEligible(key, player, action, 8, positive) {
			t.Errorf("action %d: exact active membership did not satisfy prerequisite", action)
		}
		if guild.MembershipEligible(key, player, action, 9, left) || guild.MembershipEligible(key, player, action, 9, positive) {
			t.Errorf("action %d: accepted tombstone or stale prior membership", action)
		}
	}
	for _, tc := range []struct {
		name string
		edit func(*testing.T, *GuildMembership)
	}{
		{"wrong-tenant", func(t *testing.T, e *GuildMembership) { e.Route = route(t, "tenant-b", "world-a", "opaque-A") }},
		{"wrong-world", func(t *testing.T, e *GuildMembership) { e.Route = route(t, "tenant-a", "world-b", "opaque-A") }},
		{"wrong-channel", func(t *testing.T, e *GuildMembership) { e.Route = route(t, "tenant-a", "world-a", "opaque-B") }},
		{"wrong-player", func(t *testing.T, e *GuildMembership) { e.Player = otherPlayer }},
		{"wrong-definition-revision", func(t *testing.T, e *GuildMembership) { e.DefinitionRevision++ }},
		{"zero-definition-revision", func(t *testing.T, e *GuildMembership) { e.DefinitionRevision = 0 }},
		{"future-membership", func(t *testing.T, e *GuildMembership) { e.MembershipRevision++ }},
		{"zero-membership", func(t *testing.T, e *GuildMembership) { e.MembershipRevision = 0 }},
		{"absent-evidence", func(t *testing.T, e *GuildMembership) { *e = GuildMembership{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := positive
			tc.edit(t, &e)
			if guild.MembershipEligible(key, player, GuildSubscribe, 8, e) {
				t.Fatal("accepted invalid evidence")
			}
		})
	}
	if guild.MembershipEligible(key, player, GuildSubscribe, 0, positive) ||
		guild.MembershipEligible(key, player, 0, 8, positive) ||
		guild.MembershipEligible(key, player, 255, 8, positive) ||
		guild.MembershipEligible(key, GuildPlayerID{}, GuildSubscribe, 8, positive) ||
		guild.MembershipEligible(route(t, "tenant-a", "world-a", "opaque-B"), player, GuildSubscribe, 8, positive) {
		t.Fatal("accepted invalid context")
	}
	alias := route(t, "tenant-a", "world-a", "guild-lookalike")
	invalid := GuildDefinition{}
	aliasEvidence := positive
	aliasEvidence.Route = alias
	if invalid.MembershipEligible(alias, player, GuildSubscribe, 8, aliasEvidence) {
		t.Fatal("guild-like alias manufactured membership")
	}
	if _, ok := NewGuildDefinition(key, 0); ok {
		t.Fatal("accepted missing definition revision")
	}
	if _, ok := NewGuildDefinition(WorldChannelKey{}, 1); ok {
		t.Fatal("accepted missing route")
	}
	if _, err := ParseGuildPlayerID("player contains spaces"); err == nil {
		t.Fatal("accepted invalid player identifier")
	}
}
