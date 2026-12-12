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

const exactWorldMutePath = "/v1/tenants/test-tenant/worlds/test-world/channels/test-chat/moderation/mute"

func TestActualNexVoxTimedWorldMute(t *testing.T) {
	file, player := writeFixture(t, true, true)
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var doc fixtureJSON
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	newCredential := func() string {
		t.Helper()
		var salt [32]byte
		if _, err := rand.Read(salt[:]); err != nil {
			t.Fatal(err)
		}
		return syntheticTag + base64.RawURLEncoding.EncodeToString(salt[:])
	}
	operator := newCredential()
	trade := newCredential()
	settings := newCredential()
	doc.WorldMute = &worldMuteFixtureJSON{OperatorBearer: operator, OperatorActor: "verified-moderator"}
	doc.WorldBroadcast = &worldBroadcastFixtureJSON{Quota: 10}
	doc.Trade = &tradeFixtureJSON{ManagerBearer: trade, ManagerActor: "other-trade-owner", Quota: 10}
	doc.OwnBlocks = &ownBlocksFixtureJSON{PeerBearer: settings, PeerID: "world-mute-settings-peer"}
	for _, bad := range []worldMuteFixtureJSON{
		{OperatorBearer: settings, OperatorActor: "verified-moderator"},
		{OperatorBearer: operator, OperatorActor: doc.OwnBlocks.PeerID},
	} {
		colliding := doc
		colliding.WorldMute = &bad
		if _, err := loadWorldMuteFixture(colliding); err != errFixture {
			t.Fatal("settings identity or bearer became a moderator")
		}
	}
	b, err := json.Marshal(doc)
	if err != nil || os.WriteFile(file, b, 0600) != nil {
		t.Fatal("could not write owner-only runtime fixture")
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
	defer stop()
	world := tradeDial(t, origin, player)
	defer world.Close()
	tradePeer := tradeDial(t, origin, player)
	defer tradePeer.Close()
	testWS(t, world, 2, "subscribe", map[string]string{"channel": topic}, true)
	// A later reply on the same socket fences the native subscription setup.
	// 同一连接上的后续响应作为原生订阅初始化完成的边界。
	testWS(t, world, 3, "publish", map[string]string{"channel": topic, "data": "not permitted"}, false)
	if code, _, _ := tradePost(t, origin, tradeBase+"/create", trade, `{"expectedRevision":0}`, false); code != http.StatusCreated {
		t.Fatalf("Trade authorization failed: %d", code)
	}
	testWS(t, tradePeer, 2, "subscribe", map[string]string{"channel": tradeSocketTopic}, true)
	testWS(t, tradePeer, 3, "publish", map[string]string{"channel": tradeSocketTopic, "data": "not permitted"}, false)
	if status, _ := privacyRequest(t, origin, http.MethodGet, ownBlocksURL, settings, "", ""); status != http.StatusOK {
		t.Fatal("settings route did not remain available to its own credential", status)
	}
	if status, _ := privacyRequest(t, origin, http.MethodGet, ownBlocksURL, operator, "", ""); status != http.StatusUnauthorized {
		t.Fatal("moderator credential gained access to settings", status)
	}
	checkBroadcast := func(t *testing.T, path, body string, status int) tradeWireResponse {
		t.Helper()
		code, result, _ := tradePost(t, origin, path, player, body, false)
		if code != status || status != http.StatusOK && result.ID != "" {
			t.Fatalf("unexpected broadcast response %d (want %d)", code, status)
		}
		return result
	}
	const approved = `{"targetId":"test-player","durationSeconds":3,"expectedRevision":0}`
	// Use the fixture's actual canonical subject rather than assuming any alias.
	// 使用夹具的真实规范主体，不假定昵称。
	body := strings.Replace(approved, "test-player", doc.Actor, 1)
	first := checkBroadcast(t, worldDirectPath, `{"body":"before mute"}`, http.StatusOK)
	requireTradeFrame(t, world, topic, first.ID, "before mute")
	client := &http.Client{Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()
	mute := func(t *testing.T, path, token, key, body string, want int) struct {
		Revision uint64    `json:"revision"`
		Until    time.Time `json:"mutedUntil"`
	} {
		t.Helper()
		var decoded struct {
			Revision uint64    `json:"revision"`
			Until    time.Time `json:"mutedUntil"`
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, origin+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Idempotency-Key", key)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != want {
			t.Fatalf("moderation status %d, want %d", res.StatusCode, want)
		}
		if err := json.NewDecoder(res.Body).Decode(&decoded); err != nil {
			t.Fatal(err)
		}
		return decoded
	}
	mute(t, exactWorldMutePath, player, "first-mute", body, http.StatusUnauthorized)
	mute(t, exactWorldMutePath, trade, "first-mute", body, http.StatusUnauthorized)
	mute(t, exactWorldMutePath, settings, "first-mute", body, http.StatusUnauthorized)
	mute(t, strings.Replace(exactWorldMutePath, "test-world", "other-world", 1), operator, "first-mute", body, http.StatusNotFound)
	mute(t, exactWorldMutePath, operator, "other-target", strings.Replace(body, doc.Actor, "unknown-target", 1), http.StatusNotFound)
	mute(t, exactWorldMutePath, operator, "zero-duration", strings.Replace(body, `"durationSeconds":3`, `"durationSeconds":0`, 1), http.StatusBadRequest)
	receipt := mute(t, exactWorldMutePath, operator, "first-mute", body, http.StatusOK)
	if receipt.Revision != 1 || !receipt.Until.After(time.Now()) {
		t.Fatal("mute not currently in force")
	}
	if replay := mute(t, exactWorldMutePath, operator, "first-mute", body, http.StatusOK); replay != receipt {
		t.Fatal("exact retry moved revision or expiry")
	}
	mute(t, exactWorldMutePath, operator, "first-mute", strings.Replace(body, `"durationSeconds":3`, `"durationSeconds":4`, 1), http.StatusConflict)
	// Native subscribe stays permitted while both HTTP send entrances are fenced.
	// 两个 HTTP 发送入口均受限时，原生订阅仍被允许。
	during := tradeDial(t, origin, player)
	testWS(t, during, 2, "subscribe", map[string]string{"channel": topic}, true)
	defer during.Close()
	checkBroadcast(t, worldDirectPath, `{"body":"direct denied"}`, http.StatusNotFound)
	code, old := testPost(t, client, origin, restPath, player, "legacy-check", "legacy retained", false, false)
	if code != http.StatusForbidden || old.ID != "" || len(old.Milestones) != 0 {
		t.Fatal("legacy send was not denied", code)
	}
	other := checkBroadcast(t, tradeBase+"/broadcasts", `{"body":"other channel still live"}`, http.StatusOK)
	requireTradeFrame(t, tradePeer, tradeSocketTopic, other.ID, "other channel still live")

	timer := time.NewTimer(time.Until(receipt.Until) + 25*time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	after := checkBroadcast(t, worldDirectPath, `{"body":"after expiry"}`, http.StatusOK)
	requireTradeFrame(t, world, topic, after.ID, "after expiry")
	code, old = testPost(t, client, origin, restPath, player, "legacy-check", "legacy retained", false, false)
	if code != http.StatusAccepted || old.ID == "" {
		t.Fatal("same legacy retry did not become admissible after expiry", code)
	}
	requireTradeFrame(t, world, topic, old.ID, "legacy retained")
}
