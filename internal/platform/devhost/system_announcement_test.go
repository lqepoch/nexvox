//go:build linux || darwin

package devhost

import (
	"bytes"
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

func TestActualNexVoxSystemAnnouncement(t *testing.T) {
	const (
		path        = "/v1/tenants/test-tenant/worlds/test-world/system-channels/test-chat/announcements"
		systemTopic = "v1:sy:test-tenant:test-world:test-chat"
		writerID    = "verified-system-writer"
		body        = "An owned system announcement"
	)
	baseline, viewer := writeFixture(t, true, true)
	raw, err := os.ReadFile(baseline)
	if err != nil {
		t.Fatal("read owner-only base fixture")
	}
	type systemOwner struct {
		WriterBearer          string `json:"writerBearer"`
		WriterID              string `json:"writerId"`
		AllowView             bool   `json:"allowView"`
		PublicationsPerMinute int    `json:"publicationsPerMinute"`
	}
	var fixture struct {
		fixtureJSON
		System systemOwner `json:"system"`
	}
	if json.Unmarshal(raw, &fixture.fixtureJSON) != nil {
		t.Fatal("decode owner-only base fixture")
	}
	var entropy [32]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		t.Fatal("generate independent system fixture credential")
	}
	writer := syntheticTag + base64.RawURLEncoding.EncodeToString(entropy[:])
	fixture.System = systemOwner{WriterBearer: writer, WriterID: writerID, PublicationsPerMinute: 1}
	config := func(allowView bool) string {
		t.Helper()
		fixture.System.AllowView = allowView
		path := filepath.Join(t.TempDir(), "system.json")
		data, err := json.Marshal(fixture)
		if err != nil || os.WriteFile(path, data, 0600) != nil {
			t.Fatal("write owner-only system fixture")
		}
		return path
	}
	enabled := config(true)
	unapprovedViewer := config(false)
	bin := filepath.Join(t.TempDir(), "nexvox")
	build, finish := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox")
	out, err := cmd.CombinedOutput()
	finish()
	if err != nil {
		t.Fatalf("build formal command: %v\n%s", err, out)
	}

	// Optional viewer authority is separate from the legacy World grant.
	// 可选的系统频道查看权限独立于旧版世界频道权限。
	for _, opt := range []struct {
		name, file string
	}{
		{"not_configured", baseline}, {"viewer_not_approved", unapprovedViewer},
	} {
		if !t.Run(opt.name, func(t *testing.T) {
			origin, stop := liveLocalCommand(t, bin, opt.file)
			defer stop()
			defer http.DefaultClient.CloseIdleConnections()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			peer := connectFormalSDK(t, ctx, origin, viewer, sdk.NewProtobufClient)
			defer peer.Close()
			deniedSDKSubscribe(t, ctx, peer, systemTopic)
			if opt.name == "not_configured" {
				status, _, _ := tradePost(t, origin, path, writer, `{"body":"not mounted"}`, false)
				if status != http.StatusNotFound {
					t.Fatalf("unconfigured System endpoint returned status %d", status)
				}
			}
		}) {
			t.FailNow()
		}
	}

	origin, stop := liveLocalCommand(t, bin, enabled)
	defer stop()
	defer http.DefaultClient.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	jsonPeer := connectFormalSDK(t, ctx, origin, viewer, sdk.NewJsonClient)
	defer jsonPeer.Close()
	protobufPeer := connectFormalSDK(t, ctx, origin, viewer, sdk.NewProtobufClient)
	defer protobufPeer.Close()

	world := acceptedSDKSubscribe(t, ctx, jsonPeer, topic)
	_, err = jsonPeer.Publish(ctx, topic, []byte(`{}`))
	requireSDKPermissionDenied(t, err)
	deniedSDKSubscribe(t, ctx, jsonPeer, "v1:sy:foreign:test-world:test-chat")
	deniedSDKSubscribe(t, ctx, protobufPeer, "v1:sy:test-tenant:foreign:test-chat")
	signals := [2]<-chan sdk.PublicationEvent{
		acceptedSDKSubscribe(t, ctx, jsonPeer, systemTopic),
		acceptedSDKSubscribe(t, ctx, protobufPeer, systemTopic),
	}
	for _, peer := range []*sdk.Client{jsonPeer, protobufPeer} {
		// Confirm native publish denial and fence earlier subscribe processing.
		// 确认原生发布被拒绝，并确保先前的订阅命令已处理。
		_, err := peer.Publish(ctx, systemTopic, []byte(`{}`))
		requireSDKPermissionDenied(t, err)
	}

	post := func(target, bearer, request string, keyed bool, want int) tradeWireResponse {
		t.Helper()
		status, response, _ := tradePost(t, origin, target, bearer, request, keyed)
		if status != want {
			t.Fatalf("System announcement returned status %d, want %d", status, want)
		}
		return response
	}
	const request = `{"body":"An owned system announcement"}`
	post(path, viewer, request, false, http.StatusUnauthorized)
	post(strings.Replace(path, "/tenants/test-tenant/", "/tenants/foreign/", 1), writer, request, false, http.StatusNotFound)
	post(strings.Replace(path, "/worlds/test-world/", "/worlds/foreign/", 1), writer, request, false, http.StatusNotFound)
	post(path, writer, `{"body":"not authorized","sender_id":"forged-sender"}`, false, http.StatusBadRequest)
	post(path, writer, request, true, http.StatusBadRequest)
	receipt := post(path, writer, request, false, http.StatusOK)
	if receipt.ID == "" || receipt.Status != "published" {
		t.Fatal("System announcement did not report confirmed publication")
	}
	type envelope struct {
		Version    int       `json:"protocol_version"`
		Type       string    `json:"message_type"`
		SenderKind string    `json:"sender_kind"`
		SenderID   string    `json:"sender_id"`
		Tenant     string    `json:"tenant_id"`
		World      string    `json:"world_id"`
		Kind       string    `json:"channel_kind"`
		Channel    string    `json:"channel_id"`
		ID         string    `json:"message_id"`
		Body       string    `json:"body"`
		AcceptedAt time.Time `json:"accepted_at"`
	}
	var at time.Time
	for i, inbound := range signals {
		event := awaitSDKResult(t, ctx, inbound, "matching System publication")
		decoder := json.NewDecoder(bytes.NewReader(event.Data))
		decoder.DisallowUnknownFields()
		var got envelope
		if decoder.Decode(&got) != nil || got.Version != 2 || got.Type != "system_announcement" ||
			got.SenderKind != "service" || got.SenderID != writerID || got.Tenant != "test-tenant" ||
			got.World != "test-world" || got.Kind != "system" || got.Channel != "test-chat" ||
			got.ID != receipt.ID || got.Body != body || got.AcceptedAt.IsZero() {
			t.Fatalf("SDK flavor %d did not receive the canonical System payload", i)
		}
		if i == 0 {
			at = got.AcceptedAt
		} else if !got.AcceptedAt.Equal(at) {
			t.Fatal("official SDK clients witnessed different server timestamps")
		}
	}

	const marker = "World remains independent after the System announcement"
	code, old := testPost(t, http.DefaultClient, origin, restPath, viewer, "world-after-system", marker, false, false)
	if code != http.StatusAccepted || old.ID == "" {
		t.Fatal("legacy World receipt failed after System announcement")
	}
	event := awaitSDKResult(t, ctx, world, "independent World publication")
	var got publication
	if json.Unmarshal(event.Data, &got) != nil || got.ID != old.ID || got.Body != marker {
		t.Fatal("legacy World did not receive its own exact publication")
	}
}
