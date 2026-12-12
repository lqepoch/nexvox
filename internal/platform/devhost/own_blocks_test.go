//go:build linux || darwin

package devhost

import (
	"bytes"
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
)

const ownBlocksURL = "/v1/tenants/test-tenant/settings/blocks"

func TestActualNexVoxOwnBlockSettings(t *testing.T) {
	file, first := writeFixture(t, true, true)
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var doc fixtureJSON
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	var entropy [32]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		t.Fatal(err)
	}
	second := syntheticTag + base64.RawURLEncoding.EncodeToString(entropy[:])
	doc.OwnBlocks = &ownBlocksFixtureJSON{PeerBearer: second, PeerID: "private-setting-peer"}
	enabled := filepath.Join(t.TempDir(), "own-blocks.json")
	payload, err := json.Marshal(doc)
	if err != nil || os.WriteFile(enabled, payload, 0600) != nil {
		t.Fatal("cannot write owner-only own block fixture")
	}
	bin := filepath.Join(t.TempDir(), "nexvox")
	build, stopBuild := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox")
	out, err := cmd.CombinedOutput()
	stopBuild()
	if err != nil {
		t.Fatalf("formal executable build: %v\n%s", err, out)
	}
	off, stopOff := liveLocalCommand(t, bin, file)
	if status, _ := privacyRequest(t, off, http.MethodGet, ownBlocksURL, first, "", ""); status != http.StatusNotFound {
		t.Fatalf("fixture-off settings route returned %d", status)
	}
	http.DefaultClient.CloseIdleConnections()
	stopOff()
	origin, stop := liveLocalCommand(t, bin, enabled)
	apply := func(token, key, body string, want int) uint64 {
		t.Helper()
		status, response := privacyRequest(t, origin, http.MethodPost, ownBlocksURL, token, key, body)
		if status != want {
			t.Fatalf("mutation status %d, want %d", status, want)
		}
		if status != http.StatusOK {
			return 0
		}
		var got struct {
			Revision uint64 `json:"revision"`
		}
		if err := json.Unmarshal(response, &got); err != nil || got.Revision == 0 {
			t.Fatal("invalid own-edge receipt")
		}
		return got.Revision
	}
	list := func(token string) []byte {
		t.Helper()
		status, response := privacyRequest(t, origin, http.MethodGet, ownBlocksURL, token, "", "")
		if status != http.StatusOK {
			t.Fatalf("own list status %d", status)
		}
		return response
	}
	baselineA, baselineB := list(first), list(second)
	if string(baselineA) != "{\"blocks\":[]}\n" || !bytes.Equal(baselineA, baselineB) {
		t.Fatal("fresh own lists differ or include unexpected metadata")
	}
	const blockB = `{"peerId":"private-setting-peer","blocked":true,"expectedRevision":0}`
	const wrongChangeB = `{"peerId":"private-setting-peer","blocked":false,"expectedRevision":0}`
	const blockA = `{"peerId":"test-actor","blocked":true,"expectedRevision":0}`
	const unblockB = `{"peerId":"private-setting-peer","blocked":false,"expectedRevision":1}`
	apply("unverified", "unauth", blockB, http.StatusUnauthorized)
	apply(first, "", blockB, http.StatusBadRequest)
	apply(first, "not-trusted", strings.Replace(blockB, "private-setting-peer", "out-of-scope", 1), http.StatusNotFound)
	if apply(first, "first-block", blockB, http.StatusOK) != 1 || apply(first, "first-block", blockB, http.StatusOK) != 1 {
		t.Fatal("initial own revision or exact replay incorrect")
	}
	apply(first, "first-block", wrongChangeB, http.StatusConflict)
	if got := string(list(first)); got != "{\"blocks\":[{\"peerId\":\"private-setting-peer\",\"revision\":1}]}\n" || !bytes.Equal(list(second), baselineB) {
		t.Fatal("incoming block altered the peer's own list")
	}
	apply(second, "not-my-revision", `{"peerId":"test-actor","blocked":false,"expectedRevision":1}`, http.StatusConflict)
	if apply(second, "second-block", blockA, http.StatusOK) != 1 ||
		string(list(second)) != "{\"blocks\":[{\"peerId\":\"test-actor\",\"revision\":1}]}\n" {
		t.Fatal("reciprocal account must own an independent edge")
	}
	if apply(first, "first-unblock", unblockB, http.StatusOK) != 2 ||
		apply(first, "first-block", blockB, http.StatusOK) != 1 || !bytes.Equal(list(first), baselineA) ||
		string(list(second)) != "{\"blocks\":[{\"peerId\":\"test-actor\",\"revision\":1}]}\n" {
		t.Fatal("remove/replay affected the wrong edge or resurrected the first")
	}
	if status, _ := privacyRequest(t, origin, http.MethodGet, strings.Replace(ownBlocksURL, "test-tenant", "foreign", 1), first, "", ""); status != http.StatusNotFound {
		t.Fatalf("foreign tenant own list returned %d", status)
	}

	// Privacy settings are not a World broadcast policy or a new player credential.
	// 隐私设置并不是世界广播策略，也不是新的玩家凭据。
	code, _ := testPost(t, http.DefaultClient, origin, restPath, second, "peer-cannot-send", "not a player role", false, false)
	if code != http.StatusUnauthorized {
		t.Fatal("settings-only credential became a World credential")
	}
	world := tradeDial(t, origin, first)
	testWS(t, world, 2, "subscribe", map[string]string{"channel": topic}, true)
	code, ack := testPost(t, http.DefaultClient, origin, restPath, first, "world-independent", "World unchanged", false, false)
	if code != http.StatusAccepted || ack.ID == "" {
		t.Fatal("settings changed the legacy World route")
	}
	requireTradeFrame(t, world, topic, ack.ID, "World unchanged")
	_ = world.Close()
	http.DefaultClient.CloseIdleConnections()
	stop()
}

func privacyRequest(t *testing.T, origin, method, path, token, key, body string) (int, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, origin+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	reader := io.LimitReader(response.Body, 2049)
	output, err := io.ReadAll(reader)
	if err != nil || len(output) > 2048 {
		t.Fatal("unexpected settings response size")
	}
	return response.StatusCode, output
}
