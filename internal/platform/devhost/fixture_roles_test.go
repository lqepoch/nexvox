package devhost

import (
	"crypto/rand"
	"encoding/base64"
	"testing"
)

func fixtureWithAllRoles(t *testing.T) fixtureJSON {
	t.Helper()
	bearer := func() string {
		var raw [32]byte
		if _, err := rand.Read(raw[:]); err != nil {
			t.Fatal("generate synthetic fixture credential")
		}
		return syntheticTag + base64.RawURLEncoding.EncodeToString(raw[:])
	}
	group := func(server string) *allianceFixtureJSON {
		return &allianceFixtureJSON{WriterBearer: bearer(), ServerID: server, WriterEpoch: 1, GroupID: "same-group-alias", CharacterID: "same-character"}
	}
	guild := guildFixtureJSON(*group("guild-owner"))
	return fixtureJSON{
		Bearer: bearer(), Actor: "primary-player", Tenant: "tenant", World: "world", Channel: "common", AllowSend: true, AllowSubscribe: true,
		Trade:    &tradeFixtureJSON{ManagerBearer: bearer(), ManagerActor: "trade-owner", Quota: 10},
		Alliance: group("alliance-owner"), Guild: &guild, Party: group("party-owner"), Raid: group("raid-owner"),
		OwnBlocks:      &ownBlocksFixtureJSON{PeerBearer: bearer(), PeerID: "block-peer"},
		WorldMute:      &worldMuteFixtureJSON{OperatorBearer: bearer(), OperatorActor: "world-moderator"},
		Map:            &locationFixtureJSON{WriterBearer: bearer(), ServerID: "map-owner", WriterEpoch: 1, CharacterID: "same-character", DestinationIDs: []string{"same-location"}},
		Proximity:      &locationFixtureJSON{WriterBearer: bearer(), ServerID: "nearby-owner", WriterEpoch: 1, CharacterID: "same-character", DestinationIDs: []string{"same-location"}},
		System:         &systemFixtureJSON{WriterBearer: bearer(), WriterID: "system-owner", AllowView: true, Quota: 10},
		WorldBroadcast: &worldBroadcastFixtureJSON{Quota: 10},
	}
}

type fixtureRoleFields struct {
	name          string
	bearer, actor *string
}

func allFixtureRoleFields(f *fixtureJSON) []fixtureRoleFields {
	return []fixtureRoleFields{
		{"player", &f.Bearer, &f.Actor},
		{"trade", &f.Trade.ManagerBearer, &f.Trade.ManagerActor},
		{"alliance", &f.Alliance.WriterBearer, &f.Alliance.ServerID},
		{"guild", &f.Guild.WriterBearer, &f.Guild.ServerID},
		{"party", &f.Party.WriterBearer, &f.Party.ServerID},
		{"raid", &f.Raid.WriterBearer, &f.Raid.ServerID},
		{"map", &f.Map.WriterBearer, &f.Map.ServerID},
		{"proximity", &f.Proximity.WriterBearer, &f.Proximity.ServerID},
		{"own-block", &f.OwnBlocks.PeerBearer, &f.OwnBlocks.PeerID},
		{"system", &f.System.WriterBearer, &f.System.WriterID},
		{"world-mute", &f.WorldMute.OperatorBearer, &f.WorldMute.OperatorActor},
	}
}

func TestFixtureRolesRejectEveryPairOfBearerAndActorCollisions(t *testing.T) {
	fixture := fixtureWithAllRoles(t)
	fixture.WorldHistoryViewer = &worldHistoryViewerJSON{Bearer: fixtureWithAllRoles(t).Bearer, Actor: "history-viewer"}
	if err := validateFixtureRoles(fixture); err != nil {
		t.Fatalf("independent roles and shared character rejected: %v", err)
	}
	fields := append(allFixtureRoleFields(&fixture), fixtureRoleFields{"history-viewer", &fixture.WorldHistoryViewer.Bearer, &fixture.WorldHistoryViewer.Actor})
	pairs := 0
	for i, left := range fields {
		for _, right := range fields[i+1:] {
			pairs++
			for _, scenario := range []struct {
				name string
				a, b *string
			}{
				{"bearer", left.bearer, right.bearer},
				{"actor", left.actor, right.actor},
			} {
				t.Run(left.name+"/"+right.name+"/"+scenario.name, func(t *testing.T) {
					before := *scenario.b
					defer func() { *scenario.b = before }()
					*scenario.b = *scenario.a
					if err := validateFixtureRoles(fixture); err != errFixture {
						t.Fatalf("collision not concealed: %v", err)
					}
				})
			}
		}
	}
	if pairs != 66 {
		t.Fatalf("unexpected role pair count: %d", pairs)
	}
}

func TestFixtureRolesKeepDomainsSeparateAndIgnoreAbsentFeatures(t *testing.T) {
	full := fixtureWithAllRoles(t)
	minimal := fixtureJSON{Bearer: full.Bearer, Actor: full.Actor}
	if err := validateFixtureRoles(minimal); err != nil {
		t.Fatalf("minimal setup rejected: %v", err)
	}
	full.Trade.ManagerActor = full.Bearer
	full.Guild.ServerID = "Case-owner"
	full.Raid.ServerID = "case-owner"
	if err := validateFixtureRoles(full); err != nil {
		t.Fatalf("separate exact domains rejected: %v", err)
	}
	full.Proximity.WriterBearer = ""
	if err := validateFixtureRoles(full); err != errFixture {
		t.Fatalf("partial profile accepted: %v", err)
	}
}
