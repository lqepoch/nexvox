//go:build linux || darwin

package devhost

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestFormalFixtureRejectsInvalidInputBeforeListen(t *testing.T) {
	path, _ := writeFixture(t, false, false)
	var output bytes.Buffer
	calls := 0
	listen := func(context.Context, string, string) (net.Listener, error) {
		calls++
		return nil, errors.New("unexpected listen")
	}
	err := run(t.Context(), []string{"--fixture", path, "--bind", "127.0.0.1:0"}, &output, nil, listen)
	if !errors.Is(err, errFixture) || calls != 0 || output.Len() != 0 {
		t.Fatalf("invalid fixture reached listener or announced readiness: %v, calls=%d", err, calls)
	}
}

func TestFormalFixtureCompletesOwnedRoutePreparationBeforeListen(t *testing.T) {
	path, _ := writeFixture(t, true, true)
	_, second := writeFixture(t, true, true)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc fixtureJSON
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	doc.OwnBlocks = &ownBlocksFixtureJSON{PeerBearer: second, PeerID: "startup-test-peer"}
	raw, err = json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	enabled := filepath.Join(t.TempDir(), "owned-routes.json")
	if err := os.WriteFile(enabled, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if cfg, err := loadFixture(enabled); err != nil || cfg.ownBlocks == nil {
		t.Fatalf("test requires a valid fixture and its actual moderation owner: %v", err)
	}
	var output bytes.Buffer
	calls := 0
	listen := func(_ context.Context, network, address string) (net.Listener, error) {
		calls++
		if network != "tcp4" || address != "127.0.0.1:0" {
			t.Fatalf("fixture selected another listener: %s %s", network, address)
		}
		return nil, errors.New("synthetic bind failure")
	}
	args := []string{"--fixture", enabled, "--bind", "127.0.0.1:0"}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	// The already-validated fixture still must initialize its real owner.
	// 已经校验的测试配置仍须初始化其真实所有者。
	if err := run(ctx, args, &output, nil, listen); !errors.Is(err, errRuntime) || calls != 0 || output.Len() != 0 {
		t.Fatalf("canceled owner setup reached listener or announced readiness: %v, calls=%d", err, calls)
	}
	if err := run(t.Context(), args, &output, nil, listen); !errors.Is(err, errRuntime) || calls != 1 || output.Len() != 0 {
		t.Fatalf("prepared fixture did not attempt one owned bind or announced readiness: %v, calls=%d", err, calls)
	}
}

type heldAddressOutput struct {
	address chan string
	release chan struct{}
}

func (w heldAddressOutput) Write(p []byte) (int, error) {
	w.address <- strings.TrimSpace(string(p))
	<-w.release
	return len(p), nil
}

func TestFormalOwnerCancelStopsNewAdmissionBeforeOutputReturns(t *testing.T) {
	fixture, token := writeFixture(t, true, true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	control := heldAddressOutput{address: make(chan string, 1), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(control.release) })
	defer release()
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{"--fixture", fixture, "--bind", "127.0.0.1:0"}, control, nil, (&net.ListenConfig{}).Listen)
	}()
	var endpoint string
	select {
	case endpoint = <-control.address:
	case err := <-done:
		t.Fatalf("formal listener stopped before handing out its address: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("formal listener did not print its bound address")
	}
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 2 * time.Second}
	if got, _ := testPost(t, client, endpoint, restPath, token, "owner-before-cancel", "first", false, false); got != http.StatusAccepted {
		t.Fatalf("active owner send status = %d", got)
	}
	dialer := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	wsURL := "ws://" + strings.TrimPrefix(endpoint, "http://") + socketPath
	conn, res, err := dialer.DialContext(t.Context(), wsURL, nil)
	if err != nil {
		if res != nil {
			_ = res.Body.Close()
		}
		t.Fatal("active owner did not upgrade WebSocket")
	}
	_ = conn.Close()

	// Cancellation is synchronous; the owner loop is still held in Write.
	// 取消同步生效；所有者循环仍停在 Write 中。
	cancel()
	restStatus, _ := testPost(t, client, endpoint, restPath, token, "owner-after-cancel", "second", false, false)
	conn, res, err = dialer.DialContext(t.Context(), wsURL, nil)
	if conn != nil {
		_ = conn.Close()
	}
	if res != nil {
		_ = res.Body.Close()
	}
	if restStatus != http.StatusServiceUnavailable || err == nil || res == nil ||
		res.StatusCode != http.StatusServiceUnavailable || res.Header.Get("Cache-Control") != "private, no-store" {
		socketStatus := 0
		if res != nil {
			socketStatus = res.StatusCode
		}
		t.Fatalf("canceled owner admitted new work: REST=%d, WebSocket=%d", restStatus, socketStatus)
	}
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("formal listener did not drain cleanly: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("formal listener did not finish bounded cleanup")
	}
}
