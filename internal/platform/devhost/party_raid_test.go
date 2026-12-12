//go:build linux || darwin

package devhost

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	sdk "github.com/centrifugal/centrifuge-go"
)

func TestActualNexVoxPartyRaidMembershipAdmission(t *testing.T) {
	const (
		partyPath  = "/v1/tenants/test-tenant/worlds/test-world/party-channels/test-chat/membership"
		raidPath   = "/v1/tenants/test-tenant/worlds/test-world/raid-channels/test-chat/membership"
		partyTopic = "v1:pa:test-tenant:test-world:test-chat"
		raidTopic  = "v1:ra:test-tenant:test-world:test-chat"
	)
	file, player := writeFixture(t, true, true)
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal("read local fixture")
	}
	var fixture struct {
		fixtureJSON
		Party allianceFixtureJSON `json:"party"`
		Raid  allianceFixtureJSON `json:"raid"`
	}
	if json.Unmarshal(raw, &fixture.fixtureJSON) != nil {
		t.Fatal("decode local fixture")
	}
	credential := func() string {
		t.Helper()
		var random [32]byte
		if _, err := rand.Read(random[:]); err != nil {
			t.Fatal("generate fixture credential")
		}
		return syntheticTag + base64.RawURLEncoding.EncodeToString(random[:])
	}
	partyWriter, raidWriter := credential(), credential()
	fixture.Party = allianceFixtureJSON{WriterBearer: partyWriter, ServerID: "party-owner", WriterEpoch: 2,
		GroupID: "party-group", CharacterID: "party-character"}
	fixture.Raid = allianceFixtureJSON{WriterBearer: raidWriter, ServerID: "raid-owner", WriterEpoch: 7,
		GroupID: "raid-group", CharacterID: "raid-character"}
	config := filepath.Join(t.TempDir(), "party-raid.json")
	data, err := json.Marshal(fixture)
	if err != nil || os.WriteFile(config, data, 0600) != nil {
		t.Fatal("write owner-only Party and Raid fixture")
	}
	bin := filepath.Join(t.TempDir(), "nexvox")
	build, endBuild := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox")
	output, err := cmd.CombinedOutput()
	endBuild()
	if err != nil {
		t.Fatalf("build formal command: %v\n%s", err, output)
	}
	origin, stop := liveLocalCommand(t, bin, config)
	defer stop()
	defer http.DefaultClient.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	worldPeer := connectFormalSDK(t, ctx, origin, player, sdk.NewJsonClient)
	defer worldPeer.Close()
	world := acceptedSDKSubscribe(t, ctx, worldPeer, topic)
	_, err = worldPeer.Publish(ctx, topic, []byte(`{}`))
	requireSDKPermissionDenied(t, err)

	// Each stage uses fresh sockets; no assertion concerns an existing protected subscription.
	// 每个阶段使用新连接；不对既有受保护订阅作出断言。
	checkStage := func(stage string, party, raid bool, checkForeign bool) {
		t.Helper()
		for _, flavor := range []struct {
			name string
			new  func(string, sdk.Config) *sdk.Client
		}{{"json", sdk.NewJsonClient}, {"protobuf", sdk.NewProtobufClient}} {
			if !t.Run(stage+"/"+flavor.name, func(t *testing.T) {
				peer := connectFormalSDK(t, ctx, origin, player, flavor.new)
				defer peer.Close()
				check := func(channel string, allow bool) {
					t.Helper()
					if allow {
						acceptedSDKSubscribe(t, ctx, peer, channel)
					} else {
						deniedSDKSubscribe(t, ctx, peer, channel)
					}
				}
				check(partyTopic, party)
				check(raidTopic, raid)
				if checkForeign {
					check("v1:pa:foreign:test-world:test-chat", false)
					check("v1:ra:test-tenant:foreign:test-chat", false)
				}
			}) {
				t.FailNow()
			}
		}
	}
	checkStage("no_membership", false, false, false)
	apply := func(path, actor, body string, expected int, revision uint64) {
		t.Helper()
		if code, gotRevision := postAlliance(t, origin, path, actor, body); code != expected || gotRevision != revision {
			t.Fatalf("membership status/revision = %d/%d, want %d/%d", code, gotRevision, expected, revision)
		}
	}
	const partyAdd = `{"commandId":"shared-add","definitionRevision":1,"expectedMembershipRevision":0,"changes":[{"characterId":"party-character","present":true}]}`
	const raidAdd = `{"commandId":"shared-add","definitionRevision":1,"expectedMembershipRevision":0,"changes":[{"characterId":"raid-character","present":true}]}`
	apply(partyPath, player, partyAdd, http.StatusUnauthorized, 0)
	apply(raidPath, player, raidAdd, http.StatusUnauthorized, 0)
	apply(partyPath, raidWriter, partyAdd, http.StatusUnauthorized, 0)
	apply(raidPath, partyWriter, raidAdd, http.StatusUnauthorized, 0)
	apply(strings.Replace(partyPath, "/tenants/test-tenant/", "/tenants/foreign/", 1), partyWriter, partyAdd, http.StatusNotFound, 0)
	apply(strings.Replace(raidPath, "/worlds/test-world/", "/worlds/foreign/", 1), raidWriter, raidAdd, http.StatusNotFound, 0)
	apply(partyPath, partyWriter, partyAdd, http.StatusOK, 1)
	apply(partyPath, partyWriter, partyAdd, http.StatusOK, 1)
	checkStage("party_only", true, false, false)

	apply(raidPath, raidWriter, raidAdd, http.StatusOK, 1)
	apply(raidPath, raidWriter, raidAdd, http.StatusOK, 1)
	checkStage("both_memberships", true, true, true)

	const partyRemove = `{"commandId":"shared-remove","definitionRevision":1,"expectedMembershipRevision":1,"changes":[{"characterId":"party-character","present":false}]}`
	const raidRemove = `{"commandId":"shared-remove","definitionRevision":1,"expectedMembershipRevision":1,"changes":[{"characterId":"raid-character","present":false}]}`
	apply(partyPath, partyWriter, partyRemove, http.StatusOK, 2)
	apply(partyPath, partyWriter, partyAdd, http.StatusOK, 1)
	apply(partyPath, partyWriter, strings.Replace(partyAdd, "shared-add", "stale-add", 1), http.StatusConflict, 0)
	checkStage("raid_after_party_removal", false, true, false)

	apply(raidPath, raidWriter, raidRemove, http.StatusOK, 2)
	apply(raidPath, raidWriter, raidAdd, http.StatusOK, 1)
	apply(raidPath, raidWriter, strings.Replace(raidAdd, "shared-add", "stale-add", 1), http.StatusConflict, 0)
	checkStage("both_removed", false, false, false)

	const marker = "legacy World survives Party and Raid membership changes"
	code, receipt := testPost(t, http.DefaultClient, origin, restPath, player, "world-after-party-raid", marker, false, false)
	if code != http.StatusAccepted || receipt.ID == "" {
		t.Fatal("legacy World receipt failed after unrelated membership changes")
	}
	event := awaitSDKResult(t, ctx, world, "legacy World canary")
	var got publication
	if json.Unmarshal(event.Data, &got) != nil || got.ID != receipt.ID || got.Body != marker {
		t.Fatal("legacy World canary did not match the actual receipt")
	}
}
