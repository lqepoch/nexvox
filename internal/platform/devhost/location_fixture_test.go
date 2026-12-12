package devhost

import (
	"crypto/rand"
	"encoding/base64"
	"testing"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestLocationFixtureRequiresDistinctExactWriters(t *testing.T) {
	token := func() string {
		t.Helper()
		var raw [32]byte
		if _, err := rand.Read(raw[:]); err != nil {
			t.Fatal("generate synthetic bearer")
		}
		return syntheticTag + base64.RawURLEncoding.EncodeToString(raw[:])
	}
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	room, _ := channel.ParseChannelID("room")
	key, err := channel.NewWorldChannelKey(tenant, world, room)
	if err != nil {
		t.Fatal("build exact fixture scope")
	}
	doc := fixtureJSON{Bearer: token(), Actor: "account", AllowSubscribe: true}
	if cfg, err := loadLocationFixture(doc, key); cfg != nil || err != nil {
		t.Fatal("disabled fixture changed")
	}
	doc.Map = &locationFixtureJSON{token(), "map-writer", 1, "character", []string{"a", "b"}}
	doc.Proximity = &locationFixtureJSON{token(), "nearby-writer", 3, "character", []string{"a"}}
	load := func(v fixtureJSON) (*locationFixture, error) {
		if err := validateFixtureRoles(v); err != nil {
			return nil, err
		}
		return loadLocationFixture(v, key)
	}
	for _, tc := range []struct {
		name   string
		change func(*fixtureJSON)
	}{
		{"shared bearer", func(v *fixtureJSON) { v.Proximity.WriterBearer = v.Map.WriterBearer }},
		{"shared actor", func(v *fixtureJSON) { v.Proximity.ServerID = v.Map.ServerID }},
		{"different character", func(v *fixtureJSON) { v.Proximity.CharacterID = "other" }},
		{"settings bearer", func(v *fixtureJSON) {
			v.OwnBlocks = &ownBlocksFixtureJSON{PeerBearer: v.Map.WriterBearer, PeerID: "unrelated"}
		}},
		{"no subscription grant", func(v *fixtureJSON) { v.AllowSubscribe = false }},
		{"duplicate destination", func(v *fixtureJSON) { v.Map.DestinationIDs = []string{"a", "a"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := doc
			mapCopy, proximityCopy := *c.Map, *c.Proximity
			c.Map, c.Proximity = &mapCopy, &proximityCopy
			tc.change(&c)
			if p, err := load(c); p != nil || err != errFixture {
				t.Fatal("unapproved location fixture passed")
			}
		})
	}
	for _, kind := range []channel.ChannelKind{channel.KindMap, channel.KindProximity} {
		c := doc
		if kind == channel.KindMap {
			c.Proximity = nil
		} else {
			c.Map = nil
		}
		f, err := load(c)
		if err != nil || f == nil || (f.mapWriter != nil) != (kind == channel.KindMap) ||
			(f.proximityWriter != nil) != (kind == channel.KindProximity) {
			t.Fatal("one configured kind must not require the other role")
		}
	}
}
