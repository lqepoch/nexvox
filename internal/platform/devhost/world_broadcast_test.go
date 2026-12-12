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
	"testing"
	"time"
)

const worldDirectPath = "/v1/tenants/test-tenant/worlds/test-world/channels/test-chat/broadcasts"

func TestActualNexVoxWorldDirectAndTradeQuotas(t *testing.T) {
	file, player := writeFixture(t, true, true)
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var doc fixtureJSON
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	var salt [32]byte
	if _, err := rand.Read(salt[:]); err != nil {
		t.Fatal(err)
	}
	manager := syntheticTag + base64.RawURLEncoding.EncodeToString(salt[:])
	doc.Trade = &tradeFixtureJSON{ManagerBearer: manager, ManagerActor: "verified-trade-manager", Quota: 1}
	doc.WorldBroadcast = &worldBroadcastFixtureJSON{Quota: 1}
	data, err := json.Marshal(doc)
	if err != nil || os.WriteFile(file, data, 0600) != nil {
		t.Fatal("could not write owner-only runtime options")
	}
	bin := filepath.Join(t.TempDir(), "nexvox")
	build, done := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox")
	out, err := cmd.CombinedOutput()
	done()
	if err != nil {
		t.Fatalf("formal executable build: %v\n%s", err, out)
	}
	origin, stop := liveLocalCommand(t, bin, file)
	world := tradeDial(t, origin, player)
	tradeClient := tradeDial(t, origin, player)
	check := func(path, bearer, body string, keyed bool, status int) tradeWireResponse {
		t.Helper()
		code, v, h := tradePost(t, origin, path, bearer, body, keyed)
		if code != status {
			t.Fatalf("status %d, want %d", code, status)
		}
		if code == http.StatusTooManyRequests && h.Get("Retry-After") == "" {
			t.Fatal("blocked quota did not include its bounded reset")
		}
		return v
	}
	testWS(t, world, 2, "subscribe", map[string]string{"channel": topic}, true)
	check(tradeBase+"/create", manager, `{"expectedRevision":0}`, false, http.StatusCreated)
	testWS(t, tradeClient, 2, "subscribe", map[string]string{"channel": tradeSocketTopic}, true)
	check(worldDirectPath, player, `{"body":"not an idempotent route"}`, true, http.StatusBadRequest)
	check(worldDirectPath, manager, `{"body":"manager is not a World player"}`, false, http.StatusUnauthorized)
	worldReceipt := check(worldDirectPath, player, `{"body":"World direct route"}`, false, http.StatusOK)
	if worldReceipt.ID == "" || worldReceipt.Status != "published" {
		t.Fatal("World direct route did not return broker confirmation")
	}
	requireTradeFrame(t, world, topic, worldReceipt.ID, "World direct route")
	check(worldDirectPath, player, `{"body":"World over limit"}`, false, http.StatusTooManyRequests)
	tradeReceipt := check(tradeBase+"/broadcasts", player, `{"body":"Trade still independent"}`, false, http.StatusOK)
	requireTradeFrame(t, tradeClient, tradeSocketTopic, tradeReceipt.ID, "Trade still independent")
	check(tradeBase+"/broadcasts", player, `{"body":"Trade over limit"}`, false, http.StatusTooManyRequests)
	code, old := testPost(t, http.DefaultClient, origin, restPath, player, "world-old-replay", "World historical route", false, false)
	next, replay := testPost(t, http.DefaultClient, origin, restPath, player, "world-old-replay", "World historical route", false, false)
	if code != http.StatusAccepted || next != http.StatusAccepted || old.ID == "" || old.ID != replay.ID ||
		len(old.Milestones) != 1 || old.Milestones[0] != "DELIVERY_MILESTONE_ACCEPTED" {
		t.Fatal("historical v1 World replay semantics changed")
	}
	requireTradeFrame(t, world, topic, old.ID, "World historical route")
	_ = world.Close()
	_ = tradeClient.Close()
	http.DefaultClient.CloseIdleConnections()
	stop()
}
