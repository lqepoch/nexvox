//go:build linux || darwin

package devhost

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestActualLocalContentFilterRejectsEveryMountedPublishPath(t *testing.T) {
	const blocked = "fixture-sensitive-marker"
	doc := fixtureWithAllRoles(t)
	doc.Tenant, doc.World, doc.Channel = "test-tenant", "test-world", "test-chat"
	doc.SensitiveTerms = jsontext.Value(`["` + blocked + `"]`)
	doc.MaxTextBytes = jsontext.Value(`32`)
	file := filepath.Join(t.TempDir(), "owned.json")
	fixtureData, err := json.Marshal(doc)
	if err != nil || os.WriteFile(file, fixtureData, 0600) != nil {
		t.Fatal("write protected fixture")
	}
	bin := filepath.Join(t.TempDir(), "nexvox")
	build, finish := context.WithTimeout(t.Context(), 45*time.Second)
	result, err := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox").CombinedOutput()
	finish()
	if err != nil {
		t.Fatalf("build formal executable: %v\n%s", err, result)
	}
	started := &stdoutCapture{ready: make(chan string, 1)}
	var stderr bytes.Buffer
	host := exec.CommandContext(t.Context(), bin, "--mode", "local", "--fixture", file)
	host.Env = append(os.Environ(), logLevelEnv+"=Full")
	host.Stdout, host.Stderr = started, &stderr
	if err := host.Start(); err != nil {
		t.Fatal("start formal host", err)
	}
	exited := make(chan error, 1)
	go func() { exited <- host.Wait(); close(exited) }()
	t.Cleanup(func() { _ = host.Process.Kill(); <-exited })
	var origin string
	select {
	case origin = <-started.ready:
	case <-exited:
		t.Fatal("host exited before readiness")
	case <-time.After(5 * time.Second):
		t.Fatal("owned host readiness timeout")
	}
	if !strings.HasPrefix(origin, "http://127.0.0.1:") {
		t.Fatal("not owned loopback")
	}
	world, tradePeer, system := tradeDial(t, origin, doc.Bearer), tradeDial(t, origin, doc.Bearer), tradeDial(t, origin, doc.Bearer)
	defer world.Close()
	defer tradePeer.Close()
	defer system.Close()
	if code, _, _ := tradePost(t, origin, tradeBase+"/create", doc.Trade.ManagerBearer, `{"expectedRevision":0}`, false); code != http.StatusCreated {
		t.Fatalf("Trade create: %d", code)
	}
	const systopic = "v1:sy:test-tenant:test-world:test-chat"
	testWS(t, world, 2, "subscribe", map[string]string{"channel": topic}, true)
	testWS(t, tradePeer, 2, "subscribe", map[string]string{"channel": tradeSocketTopic}, true)
	testWS(t, system, 2, "subscribe", map[string]string{"channel": systopic}, true)
	testWS(t, world, 3, "publish", map[string]string{"channel": topic, "data": "not permitted"}, false)
	testWS(t, tradePeer, 3, "publish", map[string]string{"channel": tradeSocketTopic, "data": "not permitted"}, false)
	testWS(t, system, 3, "publish", map[string]string{"channel": systopic, "data": "not permitted"}, false)

	client := &http.Client{Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()
	legacy := func(body string, want int) postReply {
		t.Helper()
		code, reply := testPost(t, client, origin, restPath, doc.Bearer, "content-key", body, false, false)
		if code != want || want != http.StatusAccepted && (reply.ID != "" || len(reply.Milestones) != 0) {
			t.Fatalf("unexpected legacy result %d, want %d", code, want)
		}
		return reply
	}
	direct := func(path, key, body string, want int) tradeWireResponse {
		t.Helper()
		code, reply, _ := tradePost(t, origin, path, key, `{"body":"`+body+`"}`, false)
		if code != want || want != http.StatusOK && (reply.ID != "" || reply.Status != "") {
			t.Fatalf("unexpected direct result %d, want %d", code, want)
		}
		return reply
	}
	const syPath = "/v1/tenants/test-tenant/worlds/test-world/system-channels/test-chat/announcements"
	asciiLimit := strings.Repeat("a", 32)
	utf8Limit := strings.Repeat("界", 10) + "ab"
	asciiTooLong := asciiLimit + "a"
	utf8TooLong := utf8Limit + "a"
	legacy(blocked, http.StatusForbidden)
	direct(worldDirectPath, doc.Bearer, blocked, http.StatusNotFound)
	direct(tradeBase+"/broadcasts", doc.Bearer, blocked, http.StatusNotFound)
	direct(syPath, doc.System.WriterBearer, blocked, http.StatusNotFound)
	for _, over := range []string{asciiTooLong, utf8TooLong} {
		legacy(over, http.StatusForbidden)
		direct(worldDirectPath, doc.Bearer, over, http.StatusNotFound)
		direct(tradeBase+"/broadcasts", doc.Bearer, over, http.StatusNotFound)
		direct(syPath, doc.System.WriterBearer, over, http.StatusNotFound)
	}
	corrected := legacy(utf8Limit, http.StatusAccepted)
	requireTradeFrame(t, world, topic, corrected.ID, utf8Limit)
	legacy(blocked, http.StatusForbidden)
	if replay := legacy(utf8Limit, http.StatusAccepted); replay.ID != corrected.ID {
		t.Fatal("exact corrected replay lost original ID")
	}
	worldAck := direct(worldDirectPath, doc.Bearer, asciiLimit, http.StatusOK)
	tradeAck := direct(tradeBase+"/broadcasts", doc.Bearer, utf8Limit, http.StatusOK)
	systemAck := direct(syPath, doc.System.WriterBearer, asciiLimit, http.StatusOK)
	requireTradeFrame(t, world, topic, worldAck.ID, asciiLimit)
	requireTradeFrame(t, tradePeer, tradeSocketTopic, tradeAck.ID, utf8Limit)
	requireTradeFrame(t, system, systopic, systemAck.ID, asciiLimit)

	_ = system.Close()
	_ = tradePeer.Close()
	_ = world.Close()

	if err := host.Process.Signal(os.Interrupt); err != nil {
		t.Fatal("stop host", err)
	}
	select {
	case err := <-exited:
		if err != nil {
			t.Fatal("host did not drain", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("host did not exit")
	}
	if started.String() != origin+"\n" || stderr.Len() == 0 || strings.Contains(stderr.String(), blocked) || strings.Contains(stderr.String(), asciiLimit) || strings.Contains(stderr.String(), utf8Limit) ||
		strings.Contains(stderr.String(), doc.Bearer) || strings.Contains(stderr.String(), doc.System.WriterBearer) {
		t.Fatal("diagnostics missed or leaked content/credentials")
	}
	doc.SensitiveTerms = nil
	doc.MaxTextBytes = nil
	disabled, err := json.Marshal(doc)
	if err != nil || os.WriteFile(file, disabled, 0600) != nil {
		t.Fatal("write filter-disabled fixture")
	}
	disabledOrigin, stop := liveLocalCommand(t, bin, file)
	defer stop()
	code, reply := testPost(t, client, disabledOrigin, restPath, doc.Bearer, "disabled-check", blocked, false, false)
	if code != http.StatusAccepted || reply.ID == "" {
		t.Fatalf("disabled filter changed legacy admission: %d", code)
	}
	code, reply = testPost(t, client, disabledOrigin, restPath, doc.Bearer, "disabled-cap", utf8TooLong, false, false)
	if code != http.StatusAccepted || reply.ID == "" {
		t.Fatalf("disabled byte limit changed legacy admission: %d", code)
	}
}
