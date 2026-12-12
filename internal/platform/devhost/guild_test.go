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

const guildMembershipPath = "/v1/tenants/test-tenant/worlds/test-world/guild-channels/test-chat/membership"
const guildTopic = "v1:gu:test-tenant:test-world:test-chat"

func TestActualNexVoxGuildMembershipAdmission(t *testing.T) {
	baseline, player := writeFixture(t, true, true)
	raw, err := os.ReadFile(baseline)
	if err != nil {
		t.Fatal(err)
	}
	var doc fixtureJSON
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	credential := func() string {
		t.Helper()
		var random [32]byte
		if _, err := rand.Read(random[:]); err != nil {
			t.Fatal(err)
		}
		return syntheticTag + base64.RawURLEncoding.EncodeToString(random[:])
	}
	writer, otherWriter := credential(), credential()
	doc.Guild = &guildFixtureJSON{WriterBearer: writer, ServerID: "guild-owner", WriterEpoch: 3, GroupID: "bound-guild", CharacterID: "guild-character"}
	doc.Alliance = &allianceFixtureJSON{WriterBearer: otherWriter, ServerID: "alliance-owner", WriterEpoch: 3, GroupID: "bound-alliance", CharacterID: "alliance-character"}
	config := filepath.Join(t.TempDir(), "guild.json")
	data, err := json.Marshal(doc)
	if err != nil || os.WriteFile(config, data, 0600) != nil {
		t.Fatal("cannot prepare owner-only guild fixture")
	}

	bin := filepath.Join(t.TempDir(), "nexvox")
	build, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox")
	out, err := cmd.CombinedOutput()
	cancel()
	if err != nil {
		t.Fatalf("formal executable build: %v\n%s", err, out)
	}
	add := `{"commandId":"guild-join","definitionRevision":1,"expectedMembershipRevision":0,"changes":[{"characterId":"guild-character","present":true}]}`
	off, stopOff := liveLocalCommand(t, bin, baseline)
	if status, _ := postAlliance(t, off, guildMembershipPath, writer, add); status != http.StatusNotFound {
		t.Fatalf("unconfigured Guild endpoint returned %d", status)
	}
	http.DefaultClient.CloseIdleConnections()
	stopOff()
	origin, stop := liveLocalCommand(t, bin, config)
	ctx, finish := context.WithTimeout(t.Context(), 15*time.Second)
	defer finish()
	jsonPeer := connectFormalSDK(t, ctx, origin, player, sdk.NewJsonClient)
	pbPeer := connectFormalSDK(t, ctx, origin, player, sdk.NewProtobufClient)
	world := acceptedSDKSubscribe(t, ctx, jsonPeer, topic)
	deniedSDKSubscribe(t, ctx, jsonPeer, guildTopic)
	deniedSDKSubscribe(t, ctx, pbPeer, guildTopic)
	deniedSDKSubscribe(t, ctx, pbPeer, allianceTopic)
	apply := func(path, token, body string, expected int) uint64 {
		t.Helper()
		status, revision := postAlliance(t, origin, path, token, body)
		if status != expected {
			t.Fatalf("Guild operation returned %d, want %d", status, expected)
		}
		return revision
	}
	apply(guildMembershipPath, player, add, http.StatusUnauthorized)
	apply(guildMembershipPath, otherWriter, add, http.StatusUnauthorized)
	apply(alliancePath, writer, add, http.StatusUnauthorized)
	apply(strings.Replace(guildMembershipPath, "test-world", "other", 1), writer, add, http.StatusNotFound)
	apply(guildMembershipPath, writer, strings.Replace(add, `"commandId":`, `"writerEpoch":3,"commandId":`, 1), http.StatusBadRequest)
	if apply(guildMembershipPath, writer, add, http.StatusOK) != 1 || apply(guildMembershipPath, writer, add, http.StatusOK) != 1 {
		t.Fatal("Guild original revision not retained on replay")
	}
	apply(guildMembershipPath, writer, strings.Replace(add, "true", "false", 1), http.StatusConflict)
	acceptedSDKSubscribe(t, ctx, jsonPeer, guildTopic)
	acceptedSDKSubscribe(t, ctx, pbPeer, guildTopic)
	deniedSDKSubscribe(t, ctx, pbPeer, "v1:gu:foreign:test-world:test-chat")
	deniedSDKSubscribe(t, ctx, pbPeer, allianceTopic)
	_, err = pbPeer.Publish(ctx, guildTopic, []byte(`{}`))
	requireSDKPermissionDenied(t, err)

	remove := `{"commandId":"guild-remove","definitionRevision":1,"expectedMembershipRevision":1,"changes":[{"characterId":"guild-character","present":false}]}`
	if apply(guildMembershipPath, writer, remove, http.StatusOK) != 2 || apply(guildMembershipPath, writer, add, http.StatusOK) != 1 {
		t.Fatal("Guild removal did not retain the original receipt")
	}
	apply(guildMembershipPath, writer, strings.Replace(add, "guild-join", "guild-stale", 1), http.StatusConflict)
	pbPeer.Close()
	fresh := connectFormalSDK(t, ctx, origin, player, sdk.NewProtobufClient)
	deniedSDKSubscribe(t, ctx, fresh, guildTopic)

	code, receipt := testPost(t, http.DefaultClient, origin, restPath, player, "world-after-guild-change", "World still active", false, false)
	if code != http.StatusAccepted || receipt.ID == "" {
		t.Fatal("legacy World receipt failed after unrelated membership change")
	}
	event := awaitSDKResult(t, ctx, world, "independent World canary")
	var message publication
	if err := json.Unmarshal(event.Data, &message); err != nil || message.ID != receipt.ID || message.Body != "World still active" {
		t.Fatal("World canary did not match the actual receipt")
	}
	fresh.Close()
	jsonPeer.Close()
	http.DefaultClient.CloseIdleConnections()
	stop()
}
