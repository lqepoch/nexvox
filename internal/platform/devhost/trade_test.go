//go:build linux || darwin

package devhost

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

const tradeBase = "/v1/tenants/test-tenant/worlds/test-world/trade-channels/test-chat"
const tradeSocketTopic = "v1:tr:test-tenant:test-world:test-chat"

func TestActualNexVoxTradeClassA(t *testing.T) {
	file, player := writeFixture(t, true, true)
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var input fixtureJSON
	if err := json.Unmarshal(raw, &input); err != nil {
		t.Fatal(err)
	}
	var seed [32]byte
	if _, err := rand.Read(seed[:]); err != nil {
		t.Fatal(err)
	}
	manager := syntheticTag + base64.RawURLEncoding.EncodeToString(seed[:])
	input.Trade = &tradeFixtureJSON{ManagerBearer: manager, ManagerActor: "trade-manager", Quota: 1}
	enabled := filepath.Join(t.TempDir(), "trade.json")
	data, err := json.Marshal(input)
	if err != nil || os.WriteFile(enabled, data, 0600) != nil {
		t.Fatal("write opt-in settings")
	}

	binary := filepath.Join(t.TempDir(), "nexvox")
	build, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", binary, "../../../cmd/nexvox")
	output, err := cmd.CombinedOutput()
	cancel()
	if err != nil {
		t.Fatalf("build formal command: %v\n%s", err, output)
	}
	disabled, stopDisabled := liveLocalCommand(t, binary, file)
	if status, _, _ := tradePost(t, disabled, tradeBase+"/broadcasts", player, `{"body":"not configured"}`, false); status != http.StatusNotFound {
		t.Fatalf("Trade was mounted without an explicit fixture: %d", status)
	}
	stopDisabled()

	origin, stop := liveLocalCommand(t, binary, enabled)
	defer stop()
	world := tradeDial(t, origin, player)
	fresh := tradeDial(t, origin, player)
	testWS(t, world, 2, "subscribe", map[string]string{"channel": topic}, true)
	testWS(t, fresh, 2, "subscribe", map[string]string{"channel": tradeSocketTopic}, false)
	request := func(path, bearer, body string, keyed bool, want int) (tradeWireResponse, http.Header) {
		t.Helper()
		code, received, headers := tradePost(t, origin, path, bearer, body, keyed)
		if code != want {
			t.Fatalf("Trade command returned %d, want %d: %+v", code, want, received)
		}
		return received, headers
	}
	request(tradeBase+"/create", player, `{"expectedRevision":0}`, false, http.StatusUnauthorized)
	request(tradeBase+"/broadcasts", manager, `{"body":"no player authority"}`, false, http.StatusUnauthorized)
	if packet, _ := request(tradeBase+"/create", manager, `{"expectedRevision":0}`, false, http.StatusCreated); packet.Revision != 1 || packet.State != "active" {
		t.Fatalf("unexpected create response: %+v", packet)
	}
	request(tradeBase+"/create", manager, `{"expectedRevision":0}`, false, http.StatusConflict)
	testWS(t, fresh, 3, "subscribe", map[string]string{"channel": "v1:tr:foreign:test-world:test-chat"}, false)
	testWS(t, fresh, 4, "subscribe", map[string]string{"channel": tradeSocketTopic}, true)

	request(tradeBase+"/broadcasts", player, `{"body":"unsupported replay"}`, true, http.StatusBadRequest)
	request(strings.Replace(tradeBase, "test-tenant", "foreign", 1)+"/broadcasts", player, `{"body":"foreign"}`, false, http.StatusNotFound)
	packet, _ := request(tradeBase+"/broadcasts", player, `{"body":"real Trade broadcast"}`, false, http.StatusOK)
	if packet.ID == "" || packet.Status != "published" {
		t.Fatalf("response was not confirmed publication: %+v", packet)
	}
	requireTradeFrame(t, fresh, tradeSocketTopic, packet.ID, "real Trade broadcast")
	_, headers := request(tradeBase+"/broadcasts", player, `{"body":"over quota"}`, false, http.StatusTooManyRequests)
	if headers.Get("Retry-After") == "" {
		t.Fatal("quota rejection omitted retry interval")
	}

	code, receipt := testPost(t, http.DefaultClient, origin, restPath, player, "legacy-world-key", "World stays separate", false, false)
	if code != http.StatusAccepted || receipt.ID == "" || receipt.ID == packet.ID {
		t.Fatal("Trade budget or typed alias affected World acceptance")
	}
	requireTradeFrame(t, world, topic, receipt.ID, "World stays separate")
	request(tradeBase+"/archive", manager, `{"expectedRevision":0}`, false, http.StatusConflict)
	if p, _ := request(tradeBase+"/archive", manager, `{"expectedRevision":1}`, false, http.StatusOK); p.Revision != 2 || p.State != "archived" {
		t.Fatalf("archive did not advance exact revision: %+v", p)
	}
	request(tradeBase+"/broadcasts", player, `{"body":"after archive"}`, false, http.StatusNotFound)
	newSocket := tradeDial(t, origin, player)
	testWS(t, newSocket, 2, "subscribe", map[string]string{"channel": tradeSocketTopic}, false)
	for _, conn := range []*websocket.Conn{fresh, world, newSocket} {
		_ = conn.Close()
	}
	http.DefaultClient.CloseIdleConnections()
	stop()
}

type tradeWireResponse struct {
	ID       string `json:"message_id"`
	Status   string `json:"status"`
	Revision uint64 `json:"revision"`
	State    string `json:"state"`
	Reason   string `json:"reason"`
	Retry    string `json:"retry"`
}

func tradePost(t *testing.T, origin, path, token, body string, keyed bool) (int, tradeWireResponse, http.Header) {
	t.Helper()
	ctx, done := context.WithTimeout(t.Context(), 2*time.Second)
	defer done()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	if keyed {
		req.Header.Set("Idempotency-Key", "not-supported")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out tradeWireResponse
	if strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
	}
	return resp.StatusCode, out, resp.Header
}

func liveLocalCommand(t *testing.T, executable, file string) (string, func()) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), executable, "--mode", "local", "--fixture", file)
	ready := &stdoutCapture{ready: make(chan string, 1)}
	var stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = ready, &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait(); close(exited) }()
	var stopped bool
	stop := func() {
		t.Helper()
		if stopped {
			return
		}
		stopped = true
		if err := cmd.Process.Signal(os.Interrupt); err != nil {
			t.Error(err)
		}
		select {
		case err := <-exited:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
			<-exited
			t.Error("formal host did not drain")
		}
	}
	t.Cleanup(stop)
	select {
	case origin := <-ready.ready:
		if !strings.HasPrefix(origin, "http://127.0.0.1:") {
			t.Fatal("unexpected local listener")
		}
		return origin, stop
	case err := <-exited:
		stopped = true
		t.Fatalf("host quit before ready: %v; %s", err, stderr.String())
	case <-time.After(5 * time.Second):
		t.Fatal("formal host did not start")
	}
	return "", stop
}

func tradeDial(t *testing.T, origin, bearer string) *websocket.Conn {
	t.Helper()
	dialer := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	ws, _, err := dialer.DialContext(t.Context(), "ws"+strings.TrimPrefix(origin, "http")+socketPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.Close() })
	testWS(t, ws, 1, "connect", map[string]string{"token": bearer}, true)
	return ws
}

func requireTradeFrame(t *testing.T, ws *websocket.Conn, topic, id, body string) {
	t.Helper()
	if err := ws.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var got testFrame
	if err := ws.ReadJSON(&got); err != nil {
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			t.Fatal("expected exact publication did not arrive")
		}
		t.Fatal(err)
	}
	if got.Push == nil || got.Push.Pub == nil || got.Push.Channel != topic || got.Push.Pub.Data.ID != id || got.Push.Pub.Data.Body != body {
		t.Fatal("publication did not match its exact authorized route, body and ID")
	}
}
