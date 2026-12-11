package standalone

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
)

func TestHostLifecycleWithRealWebSocket(t *testing.T) {
	cfg := Config{ListenAddress: "127.0.0.1:0", DrainTimeout: 5 * time.Second}
	ctx, stop := context.WithCancel(t.Context())
	t.Cleanup(stop)
	s, err := Start(ctx, cfg, centrifuge.Config{
		Authenticate: func(_ context.Context, token string) (centrifuge.Subject, error) {
			if token != "synthetic" {
				return centrifuge.Subject{}, errors.New("unknown credential")
			}
			return centrifuge.Subject{TenantID: "test", UserID: "user", ExpiresAt: time.Now().Add(time.Minute)}, nil
		},
		AuthorizeSubscribe: func(_ context.Context, _ centrifuge.Subject, key channel.WorldChannelKey) error {
			if key.World().String() == "local" && key.Channel().String() == "chat" {
				return nil
			}
			return errors.New("no grant")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop()
		if err := s.Wait(); err != nil {
			t.Error(err)
		}
	})
	if !s.Addr().Addr().IsLoopback() || s.Addr().Port() == 0 {
		t.Fatalf("invalid listener address: %v", s.Addr())
	}
	httpClient := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	t.Cleanup(httpClient.CloseIdleConnections)
	for path, status := range map[string]int{HealthPath: 204, "/other": 404} {
		response, err := httpClient.Get("http://" + s.Addr().String() + path)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != status {
			t.Errorf("%s: status=%d, want %d", path, response.StatusCode, status)
		}
	}
	ws, _, err := (&websocket.Dialer{HandshakeTimeout: time.Second}).DialContext(t.Context(), "ws://"+s.Addr().String()+WebSocketPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	if err := ws.SetReadDeadline(time.Now().Add(8 * time.Second)); err != nil {
		t.Fatal(err)
	}
	const topic = "world:test:local:chat"
	const permissionDeniedCode = 103
	for i, command := range []struct {
		body          string
		wantErrorCode uint32
	}{
		{body: `{"id":1,"connect":{"token":"synthetic"}}`},
		{body: `{"id":2,"subscribe":{"channel":"world:test:local:chat"}}`},
		// Wait for another same-socket command reply. The successful subscribe
		// acknowledgement alone does not fence upstream's offsetless setup buffer.
		// 等待同一套接字的后续命令响应；订阅确认不能单独保证上游无偏移缓冲已结束。
		{body: `{"id":3,"subscribe":{"channel":"world:test:local:ungranted"}}`, wantErrorCode: permissionDeniedCode},
	} {
		if err := ws.WriteMessage(websocket.TextMessage, []byte(command.body)); err != nil {
			t.Fatal(err)
		}
		var reply struct {
			ID    int `json:"id"`
			Error *struct {
				Code uint32 `json:"code"`
			} `json:"error"`
		}
		if err := ws.ReadJSON(&reply); err != nil || reply.ID != i+1 {
			t.Fatalf("bad reply for command %d: %v %+v", i+1, err, reply)
		}
		if command.wantErrorCode == 0 && reply.Error != nil ||
			command.wantErrorCode != 0 && (reply.Error == nil || reply.Error.Code != command.wantErrorCode) {
			t.Fatalf("wrong permission result for command %d: %+v", i+1, reply.Error)
		}
	}
	tenant, _ := channel.ParseTenantID("test")
	world, _ := channel.ParseWorldID("local")
	id, _ := channel.ParseChannelID("chat")
	key, err := channel.NewWorldChannelKey(tenant, world, id)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Publish(t.Context(), key, []byte(`{"sequence":1}`)); err != nil {
		t.Fatal(err)
	}
	var push struct {
		Push struct {
			Channel string `json:"channel"`
			Pub     struct {
				Data json.RawMessage `json:"data"`
			} `json:"pub"`
		} `json:"push"`
	}
	if err := ws.ReadJSON(&push); err != nil || push.Push.Channel != topic || string(push.Push.Pub.Data) != `{"sequence":1}` {
		t.Fatalf("bad publication: %v, %+v", err, push)
	}
	// Read concurrently so the peer acknowledges the WebSocket close control frame.
	// 并发读取，让对端能够确认 WebSocket 关闭控制帧。
	closed := make(chan error, 1)
	go func() {
		for {
			if _, _, err := ws.ReadMessage(); err != nil {
				closed <- err
				return
			}
		}
	}()
	stop()
	var waits sync.WaitGroup
	for range 8 {
		waits.Go(func() {
			if err := s.Wait(); err != nil {
				t.Error(err)
			}
		})
	}
	waits.Wait()
	var closeErr *websocket.CloseError
	if err := <-closed; !errors.As(err, &closeErr) || closeErr.Code == websocket.CloseAbnormalClosure {
		t.Fatalf("expected WebSocket close handshake: %v", err)
	}

}

func TestHostRejectsInvalidOrUnavailableListener(t *testing.T) {
	cfg := Config{ListenAddress: "0.0.0.0:0", DrainTimeout: time.Second}
	if _, err := Start(t.Context(), cfg, centrifuge.Config{}); !errors.Is(err, ErrListenAddress) {
		t.Fatalf("expected loopback validation, got %v", err)
	}
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	cfg.ListenAddress = l.Addr().String()
	if _, err := Start(t.Context(), cfg, centrifuge.Config{}); err == nil {
		t.Fatal("occupied address accepted")
	}
	cfg.ListenAddress = "127.0.0.1:0"
	if _, err := Start(t.Context(), cfg, centrifuge.Config{}); err == nil || !strings.Contains(err.Error(), "authentication") {
		t.Fatalf("expected absent auth rejection, got %v", err)
	}
}
