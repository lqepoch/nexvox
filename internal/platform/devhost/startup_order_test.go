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

type observedFormalListener struct {
	net.Listener
	once   sync.Once
	closed chan struct{}
}

func (l *observedFormalListener) Close() error {
	err := l.Listener.Close()
	l.once.Do(func() { close(l.closed) })
	return err
}

func TestFormalOwnerDrainsWhileAddressOutputIsHeld(t *testing.T) {
	fixture, token := writeFixture(t, true, true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	control := heldAddressOutput{address: make(chan string, 1), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(control.release) })
	defer release()
	closed := make(chan struct{})
	listen := func(ctx context.Context, network, address string) (net.Listener, error) {
		socket, err := (&net.ListenConfig{}).Listen(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &observedFormalListener{Listener: socket, closed: closed}, nil
	}
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{"--fixture", fixture, "--bind", "127.0.0.1:0"}, control, nil, listen)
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
	conn, _, err := dialer.DialContext(t.Context(), wsURL, nil)
	if err != nil {
		t.Fatal("active owner did not upgrade WebSocket")
	}
	defer conn.Close()
	testWS(t, conn, 1, "connect", map[string]string{"token": token}, true)

	// Neither the listener nor the established socket depends on output returning.
	// 监听器和已建立的套接字都不依赖输出返回。
	cancel()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("owned TCP listener stayed open while address output was held")
	}
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for frames := 0; ; frames++ {
		if frames == 4 {
			t.Fatal("owned WebSocket continued sending after shutdown")
		}
		_, _, err := conn.ReadMessage()
		if err == nil {
			continue
		}
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			t.Fatal("owned WebSocket stayed open while address output was held")
		}
		break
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

type refusingAddressOutput struct{}

func (refusingAddressOutput) Write([]byte) (int, error) {
	return 0, errors.New("synthetic address writer failure")
}

func TestFormalAddressWriteFailureDrainsWithoutOwnerCancel(t *testing.T) {
	fixture, _ := writeFixture(t, true, true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	closed := make(chan struct{})
	listen := func(ctx context.Context, network, address string) (net.Listener, error) {
		socket, err := (&net.ListenConfig{}).Listen(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &observedFormalListener{Listener: socket, closed: closed}, nil
	}
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{"--fixture", fixture, "--bind", "127.0.0.1:0"}, refusingAddressOutput{}, nil, listen)
	}()
	select {
	case err := <-done:
		if !errors.Is(err, errRuntime) {
			t.Fatalf("address write failure = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("address writer failure did not stop the runtime")
	}
	select {
	case <-closed:
	default:
		t.Fatal("runtime returned with its listener still open")
	}
}
