package party_test

import (
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/party"
	"github.com/lqepoch/nexvox/internal/app/raid"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

func TestPartyAndRaidKeepIndependentMembershipAndReceipts(t *testing.T) {
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	otherWorld, _ := channel.ParseWorldID("other-world")
	alias, _ := channel.ParseChannelID("same-channel")
	scope, _ := channel.NewWorldScope(tenant, world)
	foreignScope, _ := channel.NewWorldScope(tenant, otherWorld)
	partyKey, _ := channel.NewRoutingKey(channel.KindParty, scope, alias)
	raidKey, _ := channel.NewRoutingKey(channel.KindRaid, scope, alias)
	foreignRaid, _ := channel.NewRoutingKey(channel.KindRaid, foreignScope, alias)
	pDefinition, _ := channel.NewChannelDefinition(partyKey, 2, channel.ChannelActive)
	rDefinition, _ := channel.NewChannelDefinition(raidKey, 2, channel.ChannelActive)
	pGroup, _ := party.ParseGroupID("same-group")
	rGroup, _ := raid.ParseGroupID("same-group")
	character, _ := party.ParseCharacterID("fixture-character")
	now := time.Unix(500, 0).UTC()
	clock := func() time.Time { return now }
	pConfig := party.Config{
		Definition: pDefinition, Group: pGroup, WriterServerID: "game-authority", WriterEpoch: 3,
		Account: "fixture-account", Character: character, AllowSubscribe: true,
		MaxChanges: 2, MaxMembers: 4, MaxReceipts: 8, Timeout: time.Second, Now: clock,
	}
	rConfig := raid.Config{
		Definition: rDefinition, Group: rGroup, WriterServerID: pConfig.WriterServerID, WriterEpoch: pConfig.WriterEpoch,
		Account: pConfig.Account, Character: character, AllowSubscribe: true,
		MaxChanges: 2, MaxMembers: 4, MaxReceipts: 8, Timeout: time.Second, Now: clock,
	}
	pWrong, rWrong := pConfig, rConfig
	pWrong.Definition, rWrong.Definition = rDefinition, pDefinition
	if _, err := party.New(pWrong); err != party.ErrInvalid {
		t.Fatal("Party accepted a Raid definition", err)
	}
	if _, err := raid.New(rWrong); err != raid.ErrInvalid {
		t.Fatal("Raid accepted a Party definition", err)
	}
	ps, err := party.New(pConfig)
	if err != nil {
		t.Fatal(err)
	}
	rs, err := raid.New(rConfig)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	player := party.Player{Scope: scope, Account: pConfig.Account, ExpiresAt: now.Add(time.Minute)}
	pWriter := party.Writer{ServerID: pConfig.WriterServerID, Scope: scope, Group: pGroup, Epoch: 3, ExpiresAt: player.ExpiresAt}
	rWriter := raid.Writer{ServerID: rConfig.WriterServerID, Scope: scope, Group: rGroup, Epoch: 3, ExpiresAt: player.ExpiresAt}
	command, _ := message.ParseID("same-command")
	add := []party.Change{{Character: character, Present: true}}
	pDelta := party.Delta{Route: partyKey, Group: pGroup, CommandID: command, DefinitionRevision: 2, Changes: add}
	rDelta := raid.Delta{Route: raidKey, Group: rGroup, CommandID: command, DefinitionRevision: 2, Changes: add}
	if _, err := ps.Apply(ctx, pWriter, pDelta); err != nil {
		t.Fatal(err)
	}
	if err := ps.Authorize(ctx, player, partyKey, authorization.Subscribe); err != nil {
		t.Fatal("approved Party member denied", err)
	}
	if err := rs.Authorize(ctx, player, raidKey, authorization.Subscribe); err != raid.ErrDenied {
		t.Fatal("Party membership leaked into Raid", err)
	}
	for _, wrong := range []raid.Writer{
		{ServerID: player.Account, Scope: scope, Group: rGroup, Epoch: 3, ExpiresAt: player.ExpiresAt},
		{ServerID: rWriter.ServerID, Scope: foreignScope, Group: rGroup, Epoch: 3, ExpiresAt: player.ExpiresAt},
		{ServerID: rWriter.ServerID, Scope: scope, Group: rGroup, Epoch: 2, ExpiresAt: player.ExpiresAt},
		{ServerID: rWriter.ServerID, Scope: scope, Group: rGroup, Epoch: 3, ExpiresAt: now},
	} {
		if rev, err := rs.Apply(ctx, wrong, rDelta); rev != 0 || err != raid.ErrDenied {
			t.Fatalf("unapproved writer obtained a Raid receipt: %d %v", rev, err)
		}
	}
	if rev, err := rs.Apply(ctx, rWriter, rDelta); rev != 1 || err != nil {
		t.Fatalf("independent Raid command was not accepted: %d %v", rev, err)
	}
	if err := rs.Authorize(ctx, player, raidKey, authorization.Subscribe); err != nil {
		t.Fatal("approved Raid member denied", err)
	}
	for _, route := range []channel.RoutingKey{partyKey, foreignRaid} {
		if err := rs.Authorize(ctx, player, route, authorization.Subscribe); err != raid.ErrDenied {
			t.Fatal("unrelated route received Raid membership", err)
		}
	}
	for _, action := range []authorization.Action{authorization.Publish, authorization.History, authorization.Recover} {
		if err := ps.Authorize(ctx, player, partyKey, action); err != party.ErrDenied {
			t.Fatal("Party membership implied additional permission", err)
		}
		if err := rs.Authorize(ctx, player, raidKey, action); err != raid.ErrDenied {
			t.Fatal("Raid membership implied additional permission", err)
		}
	}
	remove, _ := message.ParseID("remove")
	pRemove := party.Delta{Route: partyKey, Group: pGroup, CommandID: remove, DefinitionRevision: 2,
		ExpectedMembershipRevision: 1, Changes: []party.Change{{Character: character}}}
	if rev, err := ps.Apply(ctx, pWriter, pRemove); rev != 2 || err != nil {
		t.Fatalf("Party removal not confirmed: %d %v", rev, err)
	}
	if rev, err := ps.Apply(ctx, pWriter, pDelta); rev != 1 || err != nil {
		t.Fatalf("exact replay did not return original receipt: %d %v", rev, err)
	}
	changed := pDelta
	changed.Changes = pRemove.Changes
	if rev, err := ps.Apply(ctx, pWriter, changed); rev != 0 || err != party.ErrConflict {
		t.Fatalf("changed replay accepted: %d %v", rev, err)
	}
	changed.CommandID, _ = message.ParseID("new-stale")
	if rev, err := ps.Apply(ctx, pWriter, changed); rev != 0 || err != party.ErrConflict {
		t.Fatalf("stale revision accepted: %d %v", rev, err)
	}
	if err := ps.Authorize(ctx, player, partyKey, authorization.Subscribe); err != party.ErrDenied {
		t.Fatal("stale replay restored Party membership", err)
	}
	if err := rs.Authorize(ctx, player, raidKey, authorization.Subscribe); err != nil {
		t.Fatal("Party removal affected Raid", err)
	}
}
