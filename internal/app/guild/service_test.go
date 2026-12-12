package guild_test

import (
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/alliance"
	"github.com/lqepoch/nexvox/internal/app/guild"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

func TestGuildAndAllianceKeepDistinctOwnersForSameAlias(t *testing.T) {
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	foreignWorld, _ := channel.ParseWorldID("other")
	alias, _ := channel.ParseChannelID("opaque")
	scope, _ := channel.NewWorldScope(tenant, world)
	otherScope, _ := channel.NewWorldScope(tenant, foreignWorld)
	guildKey, _ := channel.NewRoutingKey(channel.KindGuild, scope, alias)
	allianceKey, _ := channel.NewRoutingKey(channel.KindAlliance, scope, alias)
	foreignKey, _ := channel.NewRoutingKey(channel.KindGuild, otherScope, alias)
	guildDef, _ := channel.NewChannelDefinition(guildKey, 7, channel.ChannelActive)
	allianceDef, _ := channel.NewChannelDefinition(allianceKey, 7, channel.ChannelActive)
	g, _ := guild.ParseGroupID("opaque-group")
	a, _ := alliance.ParseGroupID("opaque-group")
	character, _ := guild.ParseCharacterID("canonical-character")
	now := time.Unix(30, 0)
	clock := func() time.Time { return now }
	gcfg := guild.Config{
		Definition: guildDef, Group: g, WriterServerID: "game-writer", WriterEpoch: 2,
		Account: "verified-account", Character: character, AllowSubscribe: true,
		MaxChanges: 2, MaxMembers: 2, MaxReceipts: 4, Timeout: time.Second, Now: clock,
	}
	acfg := alliance.Config{
		Definition: allianceDef, Group: a, WriterServerID: gcfg.WriterServerID, WriterEpoch: gcfg.WriterEpoch,
		Account: gcfg.Account, Character: character, AllowSubscribe: true,
		MaxChanges: 2, MaxMembers: 2, MaxReceipts: 4, Timeout: time.Second, Now: clock,
	}
	badGuild := gcfg
	badGuild.Definition = allianceDef
	if _, err := guild.New(badGuild); err != guild.ErrInvalid {
		t.Fatalf("Guild accepted an Alliance definition: %v", err)
	}
	badAlliance := acfg
	badAlliance.Definition = guildDef
	if _, err := alliance.New(badAlliance); err != alliance.ErrInvalid || err.Error() != "invalid alliance membership request" {
		t.Fatalf("Alliance compatibility changed or accepted Guild definition: %v", err)
	}
	s, err := guild.New(gcfg)
	if err != nil {
		t.Fatal(err)
	}
	other, err := alliance.New(acfg)
	if err != nil {
		t.Fatal(err)
	}
	p := guild.Player{Scope: scope, Account: gcfg.Account, ExpiresAt: now.Add(time.Minute)}
	writer := guild.Writer{ServerID: gcfg.WriterServerID, Scope: scope, Group: g, Epoch: 2, ExpiresAt: p.ExpiresAt}
	ctx := t.Context()
	sub := func(t *testing.T, route channel.RoutingKey, action authorization.Action, want error) {
		t.Helper()
		if err := s.Authorize(ctx, p, route, action); err != want {
			t.Fatalf("Guild authorization: %v, want %v", err, want)
		}
	}
	cmd, _ := message.ParseID("direct-join")
	join := guild.Delta{Route: guildKey, Group: g, CommandID: cmd, DefinitionRevision: 7,
		Changes: []guild.Change{{Character: character, Present: true}}}
	sub(t, guildKey, authorization.Subscribe, guild.ErrDenied)
	for _, bad := range []guild.Writer{
		{ServerID: writer.ServerID, Scope: otherScope, Group: g, Epoch: 2, ExpiresAt: p.ExpiresAt},
		{ServerID: writer.ServerID, Scope: scope, Group: g, Epoch: 1, ExpiresAt: p.ExpiresAt},
		{ServerID: p.Account, Scope: scope, Group: g, Epoch: 2, ExpiresAt: p.ExpiresAt},
	} {
		if rev, err := s.Apply(ctx, bad, join); rev != 0 || err != guild.ErrDenied {
			t.Fatalf("unauthorized assignment obtained a receipt: %d, %v", rev, err)
		}
	}
	if rev, err := s.Apply(ctx, writer, join); rev != 1 || err != nil {
		t.Fatalf("direct join failed: %d, %v", rev, err)
	}
	sub(t, guildKey, authorization.Subscribe, nil)
	for _, key := range []channel.RoutingKey{foreignKey, allianceKey} {
		sub(t, key, authorization.Subscribe, guild.ErrDenied)
	}
	for _, action := range []authorization.Action{authorization.Publish, authorization.Recover, authorization.History} {
		sub(t, guildKey, action, guild.ErrDenied)
	}
	if err := other.Authorize(ctx, p, allianceKey, authorization.Subscribe); err != alliance.ErrDenied {
		t.Fatalf("Guild join leaked into Alliance: %v", err)
	}
	if rev, err := other.Apply(ctx, alliance.Writer{ServerID: acfg.WriterServerID, Scope: scope, Group: a, Epoch: 2, ExpiresAt: p.ExpiresAt},
		alliance.Delta{Route: allianceKey, Group: a, CommandID: cmd, DefinitionRevision: 7, Changes: join.Changes}); rev != 1 || err != nil {
		t.Fatalf("same command in independent Alliance owner: %d, %v", rev, err)
	}
	removeID, _ := message.ParseID("direct-remove")
	remove := guild.Delta{Route: guildKey, Group: g, CommandID: removeID, DefinitionRevision: 7,
		ExpectedMembershipRevision: 1, Changes: []guild.Change{{Character: character}}}
	if rev, err := s.Apply(ctx, writer, remove); rev != 2 || err != nil {
		t.Fatalf("direct removal failed: %d, %v", rev, err)
	}
	if rev, err := s.Apply(ctx, writer, join); rev != 1 || err != nil {
		t.Fatalf("exact replay did not return historical receipt: %d, %v", rev, err)
	}
	changed := join
	changed.Changes = []guild.Change{{Character: character}}
	if rev, err := s.Apply(ctx, writer, changed); rev != 0 || err != guild.ErrConflict {
		t.Fatalf("changed replay accepted: %d, %v", rev, err)
	}
	changed.CommandID, _ = message.ParseID("new-stale")
	if rev, err := s.Apply(ctx, writer, changed); rev != 0 || err != guild.ErrConflict {
		t.Fatalf("stale wrong revision accepted: %d, %v", rev, err)
	}
	sub(t, guildKey, authorization.Subscribe, guild.ErrDenied)
	if err := other.Authorize(ctx, p, allianceKey, authorization.Subscribe); err != nil {
		t.Fatalf("Guild removal affected Alliance: %v", err)
	}
}
