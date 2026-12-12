//go:build linux || darwin

package devhost

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func requireIPv6Loopback(t *testing.T) {
	t.Helper()
	probe, err := net.Listen("tcp6", "[::1]:0")
	if errors.Is(err, syscall.EAFNOSUPPORT) || errors.Is(err, syscall.EPROTONOSUPPORT) ||
		errors.Is(err, syscall.EADDRNOTAVAIL) || errors.Is(err, syscall.ENODEV) {
		t.Skipf("literal IPv6 loopback unavailable on this runner: %v", err)
	}
	if err != nil {
		t.Fatalf("IPv6 loopback probe failed unexpectedly: %v", err)
	}
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestActualDevelopmentBinaryIPv6Loopback(t *testing.T) {
	requireIPv6Loopback(t)
	fixture, token := writeFixture(t, true, true)
	binary := filepath.Join(t.TempDir(), "nexvox-local")
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	build := exec.CommandContext(ctx, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-o", binary, "../../../cmd/nexvox-local")
	compilerOutput, err := build.CombinedOutput()
	cancel()
	if err != nil {
		t.Fatalf("build real IPv6 development binary: %v\n%s", err, compilerOutput)
	}

	output := &stdoutCapture{ready: make(chan string, 1)}
	var stderr bytes.Buffer
	host := exec.CommandContext(t.Context(), binary, "--fixture", fixture, "--bind", "[::1]:0")
	host.Stdout, host.Stderr = output, &stderr
	if err := host.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- host.Wait(); close(exited) }()
	t.Cleanup(func() { _ = host.Process.Kill(); <-exited })

	var origin string
	select {
	case origin = <-output.ready:
	case err := <-exited:
		t.Fatalf("IPv6 development process exited early: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("IPv6 development process did not become ready")
	}
	const prefix = "http://"
	literal, ok := strings.CutPrefix(origin, prefix)
	bound, err := netip.ParseAddrPort(literal)
	if !ok || err != nil || bound.Addr() != netip.IPv6Loopback() || bound.Port() == 0 || literal != bound.String() {
		t.Fatal("process did not expose one canonical IPv6 loopback origin")
	}
	// Constrain both clients to this specific literal TCP6 destination. No DNS, proxy, or IPv4 fallback.
	// 两个客户端均只连接这个确切的 TCP6 字面地址，不使用 DNS、代理或 IPv4 回退。
	dialIPv6 := func(ctx context.Context, _, target string) (net.Conn, error) {
		if target != literal {
			return nil, errors.New("client attempted a nonfixture connection")
		}
		link, err := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, "tcp6", literal)
		if err != nil {
			return nil, err
		}
		found, err := netip.ParseAddrPort(link.RemoteAddr().String())
		if err != nil || found != bound {
			_ = link.Close()
			return nil, errors.New("client did not connect to the declared IPv6 fixture")
		}
		return link, nil
	}
	transport := &http.Transport{DialContext: dialIPv6}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Timeout: 2 * time.Second, Transport: transport}

	for _, tc := range []struct {
		path, bearer string
		proxy, host  bool
		want         int
	}{
		{restPath, "", false, false, 401},
		{restPath, token, false, true, 403},
		{restPath, token, true, false, 403},
		{strings.Replace(restPath, "test-tenant", "foreign-tenant", 1), token, false, false, 404},
	} {
		code, reply := testPost(t, client, origin, tc.path, tc.bearer, "ipv6-key", sampleMessage, tc.proxy, tc.host)
		if code != tc.want || reply.ID != "" {
			t.Fatalf("IPv6 authority defense gave %d and mutation=%t; want %d and none", code, reply.ID != "", tc.want)
		}
	}

	wsDialer := websocket.Dialer{NetDialContext: dialIPv6, HandshakeTimeout: 2 * time.Second}
	ws, _, err := wsDialer.DialContext(t.Context(), "ws://"+literal+socketPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	testWS(t, ws, 1, "connect", map[string]string{"token": token}, true)
	testWS(t, ws, 2, "subscribe", map[string]string{"channel": topic}, true)

	code, receipt := testPost(t, client, origin, restPath, token, "ipv6-key", sampleMessage, false, false)
	replayCode, replay := testPost(t, client, origin, restPath, token, "ipv6-key", sampleMessage, false, false)
	if code != 202 || replayCode != 202 || receipt.ID == "" || receipt.ID != replay.ID ||
		!slices.Equal(receipt.Milestones, []string{"DELIVERY_MILESTONE_ACCEPTED"}) ||
		!slices.Equal(receipt.Milestones, replay.Milestones) {
		t.Fatal("IPv6 REST acceptance/replay did not preserve the original ID and evidence")
	}
	if err := ws.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var frame testFrame
	if err := ws.ReadJSON(&frame); err != nil || frame.Push == nil || frame.Push.Pub == nil ||
		frame.Push.Channel != topic || frame.Push.Pub.Data.ID != receipt.ID ||
		frame.Push.Pub.Data.Body != sampleMessage || frame.Push.Pub.Data.At.IsZero() {
		t.Fatalf("IPv6 WebSocket did not observe matching REST publication: %v", err)
	}

	if err := host.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := ws.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, _, err = ws.ReadMessage()
	var timeout net.Error
	if err == nil || errors.As(err, &timeout) && timeout.Timeout() {
		t.Fatalf("SIGTERM did not close the real IPv6 websocket: %v", err)
	}
	select {
	case err := <-exited:
		if err != nil {
			t.Fatalf("SIGTERM did not drain the IPv6 executable: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("IPv6 process drain exceeded its bound")
	}
	if output.String() != origin+"\n" || strings.Contains(stderr.String(), token) || strings.Contains(stderr.String(), sampleMessage) {
		t.Fatal("development binary disclosed private fixture input")
	}
}
