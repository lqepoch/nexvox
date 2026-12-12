//go:build linux || darwin

package devhost

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

const sampleMessage = "NexVox loopback 发布 😀"
const restPath = "/v1/tenants/test-tenant/worlds/test-world/channels/test-chat/messages"
const topic = "world:test-tenant:test-world:test-chat"

func writeFixture(t *testing.T, allowSend, allowSubscribe bool) (string, string) {
	t.Helper()
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatal(err)
	}
	token := syntheticTag + base64.RawURLEncoding.EncodeToString(raw[:])
	path := filepath.Join(t.TempDir(), "fixture.json")
	value := fixtureJSON{Bearer: token, Tenant: "test-tenant", World: "test-world",
		Channel: "test-chat", Actor: "test-actor", AllowSend: allowSend, AllowSubscribe: allowSubscribe}
	data, err := json.Marshal(value)
	if err != nil || os.WriteFile(path, data, 0600) != nil {
		t.Fatal("could not write owner-only fixture")
	}
	return path, token
}

func TestInputRejectsNonliteralAndUnscopedBinds(t *testing.T) {
	for _, value := range []string{"0.0.0.0:0", "[::]:0", "localhost:0", "127.0.0.2:0", "[::ffff:127.0.0.1]:0",
		"[::1%lo]:0", "192.0.2.1:123", "127.0.0.1", "127.0.0.1:65536"} {
		if options, err := input([]string{"--bind", value, "--fixture", "synthetic-path"}); options.bind.IsValid() ||
			!errors.Is(err, errBind) {
			t.Fatalf("unapproved bind %q: %v %v", value, options.bind, err)
		}
	}
	for _, good := range []string{"127.0.0.1:0", "[::1]:0"} {
		if options, err := input([]string{"--bind", good, "--fixture", "synthetic-path"}); err != nil || options.bind.String() != good {
			t.Fatalf("literal loopback bind %q rejected: %v", good, err)
		}
	}
	if _, err := input(nil); !errors.Is(err, errUsage) {
		t.Fatalf("missing fixture = %v", err)
	}
}

func TestFixtureFailsClosedAndNeverSurfacesToken(t *testing.T) {
	file, token := writeFixture(t, true, true)
	if v, err := loadFixture(file); err != nil || !v.canSend || !v.canSubscribe || v.scope.Tenant().String() != "test-tenant" {
		t.Fatalf("owner-only fixture rejected: %v", err)
	}
	link := filepath.Join(t.TempDir(), "link.json")
	if err := os.Symlink(file, link); err != nil {
		t.Fatal(err)
	}
	if _, err := loadFixture(link); !errors.Is(err, errFixture) {
		t.Fatal("fixture symlink was accepted")
	}
	if err := os.Chmod(file, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadFixture(file); !errors.Is(err, errFixture) {
		t.Fatal("world-readable fixture was accepted")
	}
	if err := os.Chmod(file, 0600); err != nil {
		t.Fatal(err)
	}
	denied, _ := writeFixture(t, false, false)
	if _, err := loadFixture(denied); !errors.Is(err, errFixture) {
		t.Fatal("fixture without explicit authority was accepted")
	}

	for _, invalid := range []string{
		fmt.Sprintf(`{"syntheticBearer":"%s","tenant":"a","tenant":"b","channel":"x","actor":"a","world":"w","allowSend":true}`, token),
		fmt.Sprintf(`{"syntheticBearer":"%s","tenant":"t","channel":"x","actor":"a","world":"w","allowSend":true,"ignored":"secret"}`, token),
		fmt.Sprintf(`{"syntheticBearer":"%s" } {}`, token),
		`{"syntheticBearer":"potential-real-token","tenant":"t","channel":"x","actor":"a","world":"w","allowSend":true}`,
		strings.Repeat(" ", maxFixtureSize+1),
	} {
		if err := os.WriteFile(file, []byte(invalid), 0600); err != nil {
			t.Fatal(err)
		}
		_, err := loadFixture(file)
		if !errors.Is(err, errFixture) || strings.Contains(err.Error(), token) || strings.Contains(err.Error(), file) {
			t.Fatalf("invalid fixture admitted or disclosed private input: %v", err)
		}
	}
}

type stdoutCapture struct {
	mu    sync.Mutex
	text  bytes.Buffer
	ready chan string
	sent  bool
}

func (c *stdoutCapture) Write(newBytes []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, err := c.text.Write(newBytes)
	if line, _, ok := strings.Cut(c.text.String(), "\n"); ok && !c.sent {
		c.sent = true
		c.ready <- line
	}
	return n, err
}

func (c *stdoutCapture) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.text.String()
}

type publication struct {
	ID   string    `json:"message_id"`
	Body string    `json:"body"`
	At   time.Time `json:"accepted_at"`
}

type testFrame struct {
	ID    int             `json:"id"`
	Error json.RawMessage `json:"error"`
	Push  *struct {
		Channel string `json:"channel"`
		Pub     *struct {
			Data publication `json:"data"`
		} `json:"pub"`
	} `json:"push"`
}

type postReply struct {
	ID         string   `json:"messageId"`
	Milestones []string `json:"milestones"`
	Reason     string   `json:"reason"`
}

func testPost(t *testing.T, client *http.Client, endpoint, target, bearer, key, body string, forward, host bool) (int, postReply) {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"body": body})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, endpoint+target, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if forward {
		req.Header.Set("Forwarded", "for=203.0.113.9")
	}
	if host {
		req.Host = "not-loopback.example.invalid"
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var result postReply
	if strings.Contains(res.Header.Get("Content-Type"), "application/json") {
		if err := json.NewDecoder(io.LimitReader(res.Body, 64*1024)).Decode(&result); err != nil {
			t.Fatal(err)
		}
	}
	return res.StatusCode, result
}

func testWS(t *testing.T, ws *websocket.Conn, id int, command string, data map[string]string, wantAllowed bool) {
	t.Helper()
	if err := ws.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := ws.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := ws.WriteJSON(map[string]any{"id": id, command: data}); err != nil {
		t.Fatal(err)
	}
	var reply testFrame
	if err := ws.ReadJSON(&reply); err != nil || reply.ID != id || (len(reply.Error) == 0) != wantAllowed {
		t.Fatalf("unexpected websocket authorization response: id=%d allowed=%t err=%v", reply.ID, len(reply.Error) == 0, err)
	}
}

func TestActualDevelopmentBinaryLoopback(t *testing.T) {
	for _, tc := range []struct {
		name    string
		command []string
	}{
		{name: "nexvox-local"},
		{name: "nexvox", command: []string{"--mode", "local"}},
	} {
		t.Run(tc.name, func(t *testing.T) { exerciseActualDevelopmentBinary(t, tc.name, tc.command) })
	}
}

func exerciseActualDevelopmentBinary(t *testing.T, name string, args []string) {
	t.Helper()
	with := func(more ...string) []string { return append(append([]string(nil), args...), more...) }
	file, token := writeFixture(t, true, true)
	work := t.TempDir()
	bin := filepath.Join(work, name)
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(buildCtx, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/"+name)
	output, err := cmd.CombinedOutput()
	cancelBuild()
	if err != nil {
		t.Fatalf("build actual development binary: %v\n%s", err, output)
	}

	if name == "nexvox" {
		for _, rejected := range [][]string{
			{"--fixture", file},
			{"--mode", "standalone", "--fixture", file},
			{"--mode", "managed-ec2", "--fixture", file},
			{"--mode", "managed-container", "--fixture", file},
			{"--mode", "ecs", "--fixture", file},
		} {
			cmd := exec.CommandContext(t.Context(), bin, rejected...)
			var stdout, stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			err := cmd.Run()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 2 || stdout.Len() != 0 ||
				!strings.Contains(stderr.String(), "--mode local") && !strings.Contains(stderr.String(), "runtime mode unavailable") ||
				strings.Contains(stderr.String(), file) || strings.Contains(stderr.String(), token) {
				t.Fatalf("unsupported mode did not fail closed with a fixed private diagnostic: %v", err)
			}
		}
	}
	// A real executable must reject wildcard networking without printing a listener or token.
	// 真实可执行文件必须拒绝通配符网络，不得打印监听地址或令牌。
	invalid := exec.CommandContext(t.Context(), bin, with("--fixture", file, "--bind", "0.0.0.0:0")...)
	failure, err := invalid.CombinedOutput()
	if err == nil || strings.Contains(string(failure), token) || strings.Contains(string(failure), "http://") {
		t.Fatalf("wildcard subprocess did not fail privately: %v", err)
	}

	started := &stdoutCapture{ready: make(chan string, 1)}
	var stderr bytes.Buffer
	host := exec.CommandContext(t.Context(), bin, with("--fixture", file, "--bind", "127.0.0.1:0")...)
	host.Stdout, host.Stderr = started, &stderr
	if err := host.Start(); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- host.Wait(); close(stopped) }()
	t.Cleanup(func() { _ = host.Process.Kill(); <-stopped })
	var endpoint string
	select {
	case endpoint = <-started.ready:
	case err := <-stopped:
		t.Fatalf("development binary exited before readiness: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("development binary did not publish a readiness address")
	}
	address, err := netip.ParseAddrPort(strings.TrimPrefix(endpoint, "http://"))
	if err != nil || address.Addr() != netip.MustParseAddr("127.0.0.1") || address.Port() == 0 {
		t.Fatal("unexpected literal listener")
	}
	trans := &http.Transport{}
	t.Cleanup(trans.CloseIdleConnections)
	client := &http.Client{Timeout: 2 * time.Second, Transport: trans}
	for _, path := range []string{"/livez", "/readyz"} {
		reply := getOps(t, client, endpoint, http.MethodGet, path, nil)
		if reply.status != http.StatusOK {
			t.Fatalf("local readiness probe returned %d", reply.status)
		}
	}
	for _, tc := range []struct {
		target, bearer string
		proxy, host    bool
		status         int
	}{
		{restPath, "", false, false, 401},
		{restPath, "non-synthetic", false, false, 401},
		{strings.Replace(restPath, "test-tenant", "another-tenant", 1), token, false, false, 404},
		{strings.Replace(restPath, "test-chat", "unprovisioned-chat", 1), token, false, false, 403},
		{restPath, token, true, false, 403},
		{restPath, token, false, true, 403},
	} {
		if code, got := testPost(t, client, endpoint, tc.target, tc.bearer, "fixture-request", sampleMessage, tc.proxy, tc.host); code != tc.status || got.ID != "" {
			t.Fatalf("precondition request gave %d and mutation=%t; want %d and none", code, got.ID != "", tc.status)
		}
	}

	dialer := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	ws, _, err := dialer.DialContext(t.Context(), "ws://"+address.String()+socketPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	testWS(t, ws, 1, "connect", map[string]string{"token": token}, true)
	testWS(t, ws, 2, "subscribe", map[string]string{"channel": "world:test-tenant:test-world:unprovisioned-chat"}, false)
	testWS(t, ws, 3, "subscribe", map[string]string{"channel": topic}, true)

	for _, testKey := range []string{"fixture-request"} {
		code, receipt := testPost(t, client, endpoint, restPath, token, testKey, sampleMessage, false, false)
		if code != 202 || receipt.ID == "" || !slices.Equal(receipt.Milestones, []string{"DELIVERY_MILESTONE_ACCEPTED"}) {
			t.Fatalf("real POST receipt = %d %+v", code, receipt)
		}
		again, repeat := testPost(t, client, endpoint, restPath, token, testKey, sampleMessage, false, false)
		if again != 202 || repeat.ID != receipt.ID {
			t.Fatal("actual replay did not keep original ID")
		}
		if err := ws.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
			t.Fatal(err)
		}
		var event testFrame
		if err := ws.ReadJSON(&event); err != nil || event.Push == nil || event.Push.Pub == nil ||
			event.Push.Channel != topic || event.Push.Pub.Data.ID != receipt.ID ||
			event.Push.Pub.Data.Body != sampleMessage || event.Push.Pub.Data.At.IsZero() {
			t.Fatalf("periodic dispatch did not produce the matching real websocket publication: %v", err)
		}
	}
	if err := host.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	if err := ws.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, _, err = ws.ReadMessage()
	var timeout net.Error
	if err == nil || errors.As(err, &timeout) && timeout.Timeout() {
		t.Fatalf("SIGINT did not cleanly close real WebSocket: %v", err)
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("actual process failed graceful shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("development binary did not drain after SIGINT")
	}
	if started.String() != endpoint+"\n" || strings.Contains(stderr.String(), token) ||
		strings.Contains(stderr.String(), sampleMessage) {
		t.Fatal("stdout/stderr exceeded the local endpoint or printed private inputs")
	}
}
