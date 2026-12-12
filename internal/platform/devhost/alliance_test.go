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
)

const alliancePath = "/v1/tenants/test-tenant/worlds/test-world/alliance-channels/test-chat/membership"
const allianceTopic = "v1:al:test-tenant:test-world:test-chat"

func TestActualNexVoxAllianceMembershipAdmission(t *testing.T) {
	baseline, player := writeFixture(t, true, true)
	raw, err := os.ReadFile(baseline)
	if err != nil {
		t.Fatal(err)
	}
	var doc fixtureJSON
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	var seed [32]byte
	if _, err := rand.Read(seed[:]); err != nil {
		t.Fatal(err)
	}
	backend := syntheticTag + base64.RawURLEncoding.EncodeToString(seed[:])
	doc.Alliance = &allianceFixtureJSON{
		WriterBearer: backend, ServerID: "verified-backend", WriterEpoch: 2,
		GroupID: "separate-game-alliance", CharacterID: "bound-player-character",
	}
	enabled := filepath.Join(t.TempDir(), "alliance.json")
	value, err := json.Marshal(doc)
	if err != nil || os.WriteFile(enabled, value, 0600) != nil {
		t.Fatal("cannot prepare owner-only alliance fixture")
	}

	bin := filepath.Join(t.TempDir(), "nexvox")
	build, done := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox")
	output, err := cmd.CombinedOutput()
	done()
	if err != nil {
		t.Fatalf("formal executable build: %v\n%s", err, output)
	}
	disabled, stopDisabled := liveLocalCommand(t, bin, baseline)
	add := `{"commandId":"join-initial","definitionRevision":1,"expectedMembershipRevision":0,"changes":[{"characterId":"bound-player-character","present":true}]}`
	if status, _ := postAlliance(t, disabled, alliancePath, backend, add); status != http.StatusNotFound {
		t.Fatalf("unconfigured Alliance route returned %d", status)
	}
	http.DefaultClient.CloseIdleConnections()
	stopDisabled()
	origin, stop := liveLocalCommand(t, bin, enabled)
	world := tradeDial(t, origin, player)
	testWS(t, world, 2, "subscribe", map[string]string{"channel": topic}, true)
	testWS(t, world, 3, "subscribe", map[string]string{"channel": allianceTopic}, false)
	testWS(t, world, 4, "subscribe", map[string]string{"channel": "v1:tr:test-tenant:test-world:test-chat"}, false)
	apply := func(path, credential, request string, status int) uint64 {
		t.Helper()
		code, revision := postAlliance(t, origin, path, credential, request)
		if code != status {
			t.Fatalf("membership returned %d, want %d", code, status)
		}
		return revision
	}
	apply(alliancePath, player, add, http.StatusUnauthorized)
	apply(strings.Replace(alliancePath, "test-world", "other", 1), backend, add, http.StatusNotFound)
	apply(strings.Replace(alliancePath, "test-chat", "different", 1), backend, add, http.StatusNotFound)
	apply(alliancePath, backend, strings.Replace(add, `"commandId":`, `"writerEpoch":99,"commandId":`, 1), http.StatusBadRequest)
	if got := apply(alliancePath, backend, add, http.StatusOK); got != 1 {
		t.Fatalf("membership revision %d", got)
	}
	if got := apply(alliancePath, backend, add, http.StatusOK); got != 1 {
		t.Fatalf("replayed revision %d", got)
	}
	apply(alliancePath, backend, strings.Replace(add, "true", "false", 1), http.StatusConflict)

	member := tradeDial(t, origin, player)
	testWS(t, member, 2, "subscribe", map[string]string{"channel": "v1:al:foreign:test-world:test-chat"}, false)
	testWS(t, member, 3, "subscribe", map[string]string{"channel": allianceTopic}, true)
	if err := member.WriteJSON(map[string]any{"id": 4, "publish": map[string]any{"channel": allianceTopic, "data": map[string]bool{"blocked": true}}}); err != nil {
		t.Fatal(err)
	}
	if err := member.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var publish testFrame
	if err := member.ReadJSON(&publish); err != nil || publish.ID != 4 || len(publish.Error) == 0 || string(publish.Error) == "null" {
		t.Fatal("Alliance granted unimplemented publish")
	}

	remove := `{"commandId":"remove-member","definitionRevision":1,"expectedMembershipRevision":1,"changes":[{"characterId":"bound-player-character","present":false}]}`
	if got := apply(alliancePath, backend, remove, http.StatusOK); got != 2 {
		t.Fatalf("removal revision %d", got)
	}
	if got := apply(alliancePath, backend, add, http.StatusOK); got != 1 {
		t.Fatalf("old replay changed its receipt: %d", got)
	}
	apply(alliancePath, backend, strings.Replace(add, "join-initial", "stale-restore", 1), http.StatusConflict)
	newSocket := tradeDial(t, origin, player)
	testWS(t, newSocket, 2, "subscribe", map[string]string{"channel": allianceTopic}, false)
	worldCode, worldReceipt := testPost(t, http.DefaultClient, origin, restPath, player, "local-world-after-remove", "World unaffected", false, false)
	if worldCode != http.StatusAccepted || worldReceipt.ID == "" {
		t.Fatal("legacy World admission changed")
	}
	requireTradeFrame(t, world, topic, worldReceipt.ID, "World unaffected")
	_ = world.Close()
	_ = member.Close()
	_ = newSocket.Close()
	http.DefaultClient.CloseIdleConnections()
	stop()
}

func postAlliance(t *testing.T, origin, path, credential, body string) (int, uint64) {
	t.Helper()
	ctx, done := context.WithTimeout(t.Context(), 2*time.Second)
	defer done()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+credential)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, 0
	}
	var r struct {
		Revision uint64 `json:"membershipRevision"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, r.Revision
}
