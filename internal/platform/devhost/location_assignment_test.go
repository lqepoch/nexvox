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

func TestActualNexVoxMapProximityAssignmentAdmission(t *testing.T) {
	const (
		base        = "/v1/tenants/test-tenant/worlds/test-world/"
		mapPath     = base + "map-assignment"
		proxPath    = base + "proximity-assignment"
		mapA        = "v1:mp:test-tenant:test-world:test-chat"
		mapB        = "v1:mp:test-tenant:test-world:map-next"
		proximityA  = "v1:px:test-tenant:test-world:test-chat"
		worldMarker = "legacy World survives Map and Proximity assignment changes"
	)
	file, player := writeFixture(t, true, true)
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal("read local fixture")
	}
	type owner struct {
		WriterBearer   string   `json:"writerBearer"`
		ServerID       string   `json:"serverId"`
		WriterEpoch    uint64   `json:"writerEpoch"`
		CharacterID    string   `json:"characterId"`
		DestinationIDs []string `json:"destinationIds"`
	}
	var fixture struct {
		fixtureJSON
		Map       owner `json:"map"`
		Proximity owner `json:"proximity"`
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
	mapWriter, proximityWriter := credential(), credential()
	fixture.Map = owner{mapWriter, "map-owner", 3, "player-character", []string{"test-chat", "map-next"}}
	fixture.Proximity = owner{proximityWriter, "proximity-owner", 8, "player-character", []string{"test-chat", "grid-next"}}
	config := filepath.Join(t.TempDir(), "location.json")
	data, err := json.Marshal(fixture)
	if err != nil || os.WriteFile(config, data, 0600) != nil {
		t.Fatal("write owner-only location fixture")
	}
	bin := filepath.Join(t.TempDir(), "nexvox")
	build, endBuild := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox")
	out, err := cmd.CombinedOutput()
	endBuild()
	if err != nil {
		t.Fatalf("build formal command: %v\n%s", err, out)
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

	// Fresh sockets only; no claim about retiring earlier subscriptions.
	// 仅测试新连接；不对先前订阅是否被撤销作出断言。
	stage := func(name string, a, b, px, checkForeign bool) {
		t.Helper()
		for _, flavor := range []struct {
			name string
			new  func(string, sdk.Config) *sdk.Client
		}{{"json", sdk.NewJsonClient}, {"protobuf", sdk.NewProtobufClient}} {
			if !t.Run(name+"/"+flavor.name, func(t *testing.T) {
				peer := connectFormalSDK(t, ctx, origin, player, flavor.new)
				defer peer.Close()
				check := func(key string, allow bool) {
					t.Helper()
					if allow {
						acceptedSDKSubscribe(t, ctx, peer, key)
					} else {
						deniedSDKSubscribe(t, ctx, peer, key)
					}
				}
				check(mapA, a)
				check(mapB, b)
				check(proximityA, px)
				if checkForeign {
					check("v1:mp:foreign:test-world:test-chat", false)
					check("v1:px:test-tenant:foreign:test-chat", false)
				}
			}) {
				t.FailNow()
			}
		}
	}
	apply := func(path, actor, body string, expected int, revision uint64) {
		t.Helper()
		op, done := context.WithTimeout(ctx, 2*time.Second)
		defer done()
		req, err := http.NewRequestWithContext(op, http.MethodPost, origin+path, strings.NewReader(body))
		if err != nil {
			t.Fatal("create owned assignment request")
		}
		req.Header.Set("Authorization", "Bearer "+actor)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal("owned location assignment request failed")
		}
		defer resp.Body.Close()
		if resp.StatusCode != expected {
			t.Fatalf("assignment status = %d, want %d", resp.StatusCode, expected)
		}
		if expected == http.StatusOK {
			var got struct {
				Revision uint64 `json:"revision"`
			}
			if err := json.NewDecoder(io.LimitReader(resp.Body, 1024)).Decode(&got); err != nil || got.Revision != revision {
				t.Fatalf("assignment revision = %d, want %d", got.Revision, revision)
			}
		}
	}
	stage("unassigned", false, false, false, false)
	const first = `{"commandId":"shared-first","characterId":"player-character","expectedRevision":0,"destinationId":"test-chat"}`
	apply(mapPath, player, first, http.StatusUnauthorized, 0)
	apply(proxPath, player, first, http.StatusUnauthorized, 0)
	apply(mapPath, proximityWriter, first, http.StatusUnauthorized, 0)
	apply(proxPath, mapWriter, first, http.StatusUnauthorized, 0)
	apply(strings.Replace(mapPath, "/tenants/test-tenant/", "/tenants/foreign/", 1), mapWriter, first, http.StatusNotFound, 0)
	apply(strings.Replace(proxPath, "/worlds/test-world/", "/worlds/foreign/", 1), proximityWriter, first, http.StatusNotFound, 0)
	apply(mapPath, mapWriter, `{"commandId":"missing-destination","characterId":"player-character","expectedRevision":0}`, http.StatusBadRequest, 0)
	apply(proxPath, proximityWriter, `{"commandId":"bad-destination-type","characterId":"player-character","expectedRevision":0,"destinationId":0}`, http.StatusBadRequest, 0)

	apply(proxPath, proximityWriter, first, http.StatusOK, 1)
	apply(proxPath, proximityWriter, first, http.StatusOK, 1)
	stage("proximity_only_same_alias", false, false, true, false)
	apply(mapPath, mapWriter, first, http.StatusOK, 1)
	apply(mapPath, mapWriter, first, http.StatusOK, 1)
	stage("map_a_and_proximity_a", true, false, true, true)

	const move = `{"commandId":"map-move","characterId":"player-character","expectedRevision":1,"destinationId":"map-next"}`
	apply(mapPath, mapWriter, move, http.StatusOK, 2)
	apply(mapPath, mapWriter, first, http.StatusOK, 1)
	apply(mapPath, mapWriter, strings.Replace(first, "shared-first", "stale-map", 1), http.StatusConflict, 0)
	stage("map_b_and_proximity_a", false, true, true, false)

	const clearProximity = `{"commandId":"shared-clear","characterId":"player-character","expectedRevision":1,"destinationId":null}`
	apply(proxPath, proximityWriter, clearProximity, http.StatusOK, 2)
	apply(proxPath, proximityWriter, clearProximity, http.StatusOK, 2)
	apply(proxPath, proximityWriter, first, http.StatusOK, 1)
	stage("map_b_after_proximity_clear", false, true, false, false)

	const clearMap = `{"commandId":"shared-clear","characterId":"player-character","expectedRevision":2,"destinationId":null}`
	apply(mapPath, mapWriter, clearMap, http.StatusOK, 3)
	apply(mapPath, mapWriter, clearMap, http.StatusOK, 3)
	stage("cleared", false, false, false, false)

	code, receipt := testPost(t, http.DefaultClient, origin, restPath, player, "world-after-location-change", worldMarker, false, false)
	if code != http.StatusAccepted || receipt.ID == "" {
		t.Fatal("legacy World receipt failed after independent assignment changes")
	}
	event := awaitSDKResult(t, ctx, world, "unchanged legacy World canary")
	var got publication
	if json.Unmarshal(event.Data, &got) != nil || got.ID != receipt.ID || got.Body != worldMarker {
		t.Fatal("legacy World canary did not match its receipt")
	}
}
