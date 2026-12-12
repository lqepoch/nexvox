//go:build linux || darwin

package devhost

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

type compositionRecords chan string

func (r compositionRecords) Write(p []byte) (int, error) {
	select {
	case r <- string(p):
		return len(p), nil
	default:
		return 0, io.ErrShortWrite
	}
}

func TestLocalRealtimeSharesProcessDiagnostics(t *testing.T) {
	file, token := writeFixture(t, true, true)
	out := &stdoutCapture{ready: make(chan string, 1)}
	records := make(compositionRecords, 8)
	logger, err := logging.New(logging.Config{Level: logging.Low}, records)
	if err != nil {
		t.Fatal(err)
	}
	pump, err := logging.NewPump(logger, 8)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = pump.Shutdown(stop)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{"--fixture", file, "--bind", "127.0.0.1:0"}, out, pump, (&net.ListenConfig{}).Listen)
		close(done)
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(4 * time.Second):
			t.Error("owned local host did not exit during cleanup")
		}
	}()
	var endpoint string
	select {
	case endpoint = <-out.ready:
	case err := <-done:
		t.Fatalf("host stopped before publishing readiness: %v", err)
	case <-ctx.Done():
		t.Fatal("missing local endpoint")
	}
	address, err := netip.ParseAddrPort(strings.TrimPrefix(endpoint, "http://"))
	if err != nil || !address.Addr().IsLoopback() || address.Port() == 0 {
		t.Fatal("unexpected local endpoint")
	}
	// Wait for the startup event to fence the only pre-traffic producer.
	// 等待启动事件，确保请求前的唯一日志生产事件已处理。
	checkRecord := func(component, event, reason string) {
		t.Helper()
		select {
		case line := <-records:
			if strings.Contains(line, token) || strings.Contains(line, topic) || strings.Contains(line, file) || strings.Contains(line, address.String()) {
				t.Fatal("diagnostics included fixture or runtime data")
			}
			var got struct {
				Time      time.Time `json:"time"`
				Component string    `json:"component"`
				Event     string    `json:"event"`
				Severity  string    `json:"severity"`
				Reason    string    `json:"reason"`
			}
			dec := json.NewDecoder(strings.NewReader(line))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&got); err != nil || got.Time.IsZero() || got.Component != component ||
				got.Event != event || got.Reason != reason || !errors.Is(dec.Decode(new(any)), io.EOF) {
				t.Fatalf("expected diagnostic %s/%s/%s", component, event, reason)
			}
		case <-ctx.Done():
			t.Fatal("missing process diagnostic event")
		}
	}
	checkRecord("platform", "module_started", "")

	var sockets []*websocket.Conn
	connect := func(credential string, allowed bool) *websocket.Conn {
		t.Helper()
		dialer := websocket.Dialer{HandshakeTimeout: time.Second, NetDialContext: func(ctx context.Context, network, target string) (net.Conn, error) {
			if target != address.String() {
				return nil, errors.New("unexpected local websocket destination")
			}
			return (&net.Dialer{}).DialContext(ctx, network, target)
		}}
		ws, response, err := dialer.DialContext(ctx, "ws://"+address.String()+socketPath, nil)
		if err != nil {
			if response != nil {
				response.Body.Close()
			}
			t.Fatalf("local websocket handshake: %v", err)
		}
		sockets = append(sockets, ws)
		t.Cleanup(func() { ws.Close() })
		testWS(t, ws, 1, "connect", map[string]string{"token": credential}, allowed)
		return ws
	}
	low := connect(token, true)
	testWS(t, low, 2, "subscribe", map[string]string{"channel": topic}, true)
	if got := pump.Stats().Filtered; got != 2 {
		t.Fatalf("Low filtered %d callback events, want 2", got)
	}
	if err := logger.SetLevel(logging.Medium); err != nil {
		t.Fatal(err)
	}
	medium := connect(token, true)
	checkRecord("realtime", "work_completed", "")
	testWS(t, medium, 2, "subscribe", map[string]string{"channel": topic}, true)
	checkRecord("realtime", "work_completed", "")
	if err := logger.SetLevel(logging.Full); err != nil {
		t.Fatal(err)
	}
	connect("", false)
	checkRecord("realtime", "request_rejected", "not_allowed")
	if err := logger.SetLevel(logging.Off); err != nil {
		t.Fatal(err)
	}
	off := connect(token, true)
	testWS(t, off, 2, "subscribe", map[string]string{"channel": topic}, true)
	connect("", false)
	if got := pump.Stats().Filtered; got != 5 {
		t.Fatalf("Low and Off filtered %d callback events, want 5", got)
	}

	// End fixture clients before testing diagnostics shutdown, not socket close timing.
	// 先关闭验证客户端，仅测试诊断关闭，不衡量套接字关闭时序。
	for _, ws := range sockets {
		_ = ws.Close()
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("owned local host did not shut down")
	}
	stop, stopCancel := context.WithTimeout(t.Context(), time.Second)
	defer stopCancel()
	if err := pump.Shutdown(stop); err != nil {
		t.Fatal(err)
	}
	select {
	case <-records:
		t.Fatal("unexpected Low/Off or duplicate diagnostic event")
	default:
	}
	if got := out.String(); got != endpoint+"\n" {
		t.Fatal("stdout changed from the single endpoint line")
	}
}
