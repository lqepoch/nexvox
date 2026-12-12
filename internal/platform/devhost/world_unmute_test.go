//go:build linux || darwin

package devhost

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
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

func TestActualNexVoxExplicitWorldUnmute(t *testing.T) {
	const unmutePath = "/v1/tenants/test-tenant/worlds/test-world/channels/test-chat/moderation/unmute"
	file, player := writeFixture(t, true, true)
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal("read World moderation fixture")
	}
	var cfg fixtureJSON
	if json.Unmarshal(raw, &cfg) != nil {
		t.Fatal("decode World moderation fixture")
	}
	credential := func() string {
		t.Helper()
		var random [32]byte
		if _, err := rand.Read(random[:]); err != nil {
			t.Fatal("generate independent fixture credential")
		}
		return syntheticTag + base64.RawURLEncoding.EncodeToString(random[:])
	}
	moderator, tradeManager := credential(), credential()
	cfg.WorldMute = &worldMuteFixtureJSON{OperatorBearer: moderator, OperatorActor: "unmute-moderator"}
	cfg.WorldBroadcast = &worldBroadcastFixtureJSON{Quota: 4}
	cfg.Trade = &tradeFixtureJSON{ManagerBearer: tradeManager, ManagerActor: "unmute-trade-manager", Quota: 4}
	config := filepath.Join(t.TempDir(), "world-unmute.json")
	data, err := json.Marshal(cfg)
	if err != nil || os.WriteFile(config, data, 0600) != nil {
		t.Fatal("write private World unmute fixture")
	}
	binary := filepath.Join(t.TempDir(), "nexvox")
	build, endBuild := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"),
		"build", "-mod=readonly", "-o", binary, "../../../cmd/nexvox")
	output, err := cmd.CombinedOutput()
	endBuild()
	if err != nil {
		t.Fatalf("build formal command: %v\n%s", err, output)
	}
	origin, stop := liveLocalCommand(t, binary, config)
	defer stop()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	peer := connectFormalSDK(t, ctx, origin, player, sdk.NewJsonClient)
	defer peer.Close()
	publications := acceptedSDKSubscribe(t, ctx, peer, topic)
	// Fence native subscription setup before publishing any marker.
	// 在发布任何标记前，先确认原生订阅已处理。
	_, err = peer.Publish(ctx, topic, []byte(`{}`))
	requireSDKPermissionDenied(t, err)

	client := &http.Client{Transport: &http.Transport{}, Timeout: 2 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	defer http.DefaultClient.CloseIdleConnections()
	type moderationReceipt struct {
		Revision uint64    `json:"revision"`
		Until    time.Time `json:"mutedUntil"`
	}
	command := func(path, token, key, body string, want int) moderationReceipt {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+path, strings.NewReader(body))
		if err != nil {
			t.Fatal("create owned moderation command")
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal("owned moderation command failed")
		}
		defer resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("moderation HTTP status = %d, want %d", resp.StatusCode, want)
		}
		var receipt moderationReceipt
		if want == http.StatusOK && json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&receipt) != nil {
			t.Fatal("invalid moderation response receipt")
		}
		return receipt
	}
	bodyFor := func(tmpl string) string {
		return strings.Replace(tmpl, "fixture-subject", cfg.Actor, 1)
	}
	muteBody := bodyFor(`{"targetId":"fixture-subject","durationSeconds":45,"expectedRevision":0}`)
	clearBody := bodyFor(`{"targetId":"fixture-subject","expectedRevision":1}`)
	muted := command(exactWorldMutePath, moderator, "unmute-original-mute", muteBody, http.StatusOK)
	if muted.Revision != 1 || time.Until(muted.Until) < 30*time.Second {
		t.Fatal("original timed mute did not establish a live unexpired revision")
	}
	const legacyKey, legacyBody = "legacy-explicit-unmute", "World legacy accepted after explicit clear"
	code, old := testPost(t, client, origin, restPath, player, legacyKey, legacyBody, false, false)
	if code != http.StatusForbidden || old.ID != "" || len(old.Milestones) != 0 {
		t.Fatal("legacy send was not denied while muted")
	}
	code, direct, _ := tradePost(t, origin, worldDirectPath, player, `{"body":"muted direct message must not be published"}`, false)
	if code != http.StatusNotFound || direct.ID != "" {
		t.Fatal("direct World send was not denied while muted")
	}

	command(unmutePath, player, "unmute-clear", clearBody, http.StatusUnauthorized)
	command(unmutePath, tradeManager, "unmute-clear", clearBody, http.StatusUnauthorized)
	command(strings.Replace(unmutePath, "/worlds/test-world/", "/worlds/foreign/", 1), moderator,
		"unmute-clear", clearBody, http.StatusNotFound)
	command(unmutePath, moderator, "", clearBody, http.StatusBadRequest)
	command(unmutePath, moderator, "unmute-bad-field",
		bodyFor(`{"targetId":"fixture-subject","expectedRevision":1,"durationSeconds":1}`), http.StatusBadRequest)
	command(unmutePath, moderator, "unmute-original-mute", clearBody, http.StatusConflict)
	cleared := command(unmutePath, moderator, "unmute-clear", clearBody, http.StatusOK)
	if cleared.Revision != 2 || !cleared.Until.IsZero() {
		t.Fatal("explicit clear did not return its own revision-only receipt")
	}
	if replay := command(exactWorldMutePath, moderator, "unmute-original-mute", muteBody, http.StatusOK); replay.Revision != muted.Revision || !replay.Until.Equal(muted.Until) {
		t.Fatal("exact old mute did not return its original historical receipt")
	}
	if replay := command(unmutePath, moderator, "unmute-clear", clearBody, http.StatusOK); replay != cleared {
		t.Fatal("exact clear replay changed its receipt")
	}
	command(exactWorldMutePath, moderator, "unmute-clear",
		bodyFor(`{"targetId":"fixture-subject","durationSeconds":45,"expectedRevision":2}`), http.StatusConflict)
	command(unmutePath, moderator, "unmute-stale", clearBody, http.StatusConflict)

	check := func(id, body string) {
		t.Helper()
		event := awaitSDKResult(t, ctx, publications, "exact World publication after explicit clear")
		var got publication
		if json.Unmarshal(event.Data, &got) != nil || got.ID != id || got.Body != body {
			t.Fatal("World SDK did not receive its exact authorized marker")
		}
	}
	const directBody = "World direct published after explicit clear"
	code, direct, _ = tradePost(t, origin, worldDirectPath, player, `{"body":"World direct published after explicit clear"}`, false)
	if code != http.StatusOK || direct.ID == "" || direct.Status != "published" {
		t.Fatal("direct World send did not become admissible after clear and historical mute replay")
	}
	check(direct.ID, directBody)
	code, old = testPost(t, client, origin, restPath, player, legacyKey, legacyBody, false, false)
	if code != http.StatusAccepted || old.ID == "" || old.ID == direct.ID {
		t.Fatal("legacy World send did not become admissible after explicit clear")
	}
	check(old.ID, legacyBody)
	if time.Until(muted.Until) < 20*time.Second {
		t.Fatal("test did not prove both deliveries well before original mute expiry")
	}
}
