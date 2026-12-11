package realtime_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
)

// The first accepted socket gets a test-only write barrier to model a reader
// whose TCP receive window stopped advancing. No kernel-buffer guess or flood is needed.
// 首个套接字使用测试专用写入栅栏，模拟接收窗口停止推进的读取端；无需猜测缓冲区或发洪泛流量。
type blockedWriteListener struct {
	net.Listener
	first bool
	ctx   context.Context
	gate  *blockedWriteGate
}

type blockedWriteGate struct {
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
	notice  sync.Once
}

func (l *blockedWriteListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if l.first {
		return conn, nil
	}
	l.first = true
	return &blockedWriteConn{Conn: conn, ctx: l.ctx, gate: l.gate}, nil
}

type blockedWriteConn struct {
	net.Conn
	ctx  context.Context
	gate *blockedWriteGate
}

func (c *blockedWriteConn) Write(frame []byte) (int, error) {
	if c.gate.armed.Load() {
		c.gate.notice.Do(func() { close(c.gate.entered) })
		select {
		case <-c.gate.release:
		case <-c.ctx.Done():
			return 0, c.ctx.Err()
		}
	}
	return c.Conn.Write(frame)
}

func TestCentrifugeSlowSubscriberDoesNotStallAnotherTenant(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	keys, topics, tenants := makeTopics(t)
	transport, endpoint, gate := startBlockedWriteFixture(ctx, t, tenants)
	encoding := parityEncoding{
		subprotocol: "centrifuge-json",
		messageType: websocket.TextMessage,
		encoder:     protocol.NewJSONCommandEncoder().Encode,
		decoder:     func(data []byte) parityReplyDecoder { return protocol.NewJSONReplyDecoder(data) },
	}
	var peers [2]*parityPeer
	for i := range peers {
		p := openParityPeer(ctx, t, endpoint, encoding)
		if reply := p.exchange(ctx, t, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: tenants[i]}}); reply.Error != nil || reply.Connect == nil {
			t.Fatalf("connect: %v", reply)
		}
		p.expectDenied(ctx, t, &protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topics[1-i]}})
		if reply := p.exchange(ctx, t, &protocol.Command{Id: 3, Subscribe: &protocol.SubscribeRequest{Channel: topics[i]}}); reply.Error != nil || reply.Subscribe == nil {
			t.Fatalf("subscribe: %v", reply)
		}
		peers[i] = p
	}
	publish := func(k int, payload []byte) {
		t.Helper()
		if err := transport.Publish(ctx, keys[k], payload); err != nil {
			t.Fatal(err)
		}
	}
	slow := func(i int) []byte { return []byte(fmt.Sprintf(`{"slow":%d,"pad":"%s"}`, i, strings.Repeat("x", 1024))) }
	fast := func(i int) []byte { return []byte(fmt.Sprintf(`{"fast":%d}`, i)) }
	gate.armed.Store(true)
	publish(0, slow(0))
	select {
	case <-gate.entered:
	case <-ctx.Done():
		t.Fatal("slow subscriber never entered its transport write barrier")
	}
	// The gated writer is already inside Write before any healthy publication.
	// 发布健康租户消息之前，受控写入端已进入 Write。
	for i := 1; i < 4; i++ {
		publish(0, slow(i))
		publish(1, fast(i))
	}
	publish(1, fast(4))
	for i := 1; i <= 4; i++ {
		peers[1].expectPublication(ctx, t, topics[1], fast(i))
	}
	// Exercise recovery below the queue cap. Queue overflow and disconnect are not inferred.
	// 验证低于队列上限时的恢复，不推断溢出或断开。
	close(gate.release)
	for i := 0; i < 4; i++ {
		peers[0].expectPublication(ctx, t, topics[0], slow(i))
	}
	peers[0].closeNormally(ctx, t)
	peers[1].closeNormally(ctx, t)
}

func startBlockedWriteFixture(ctx context.Context, t *testing.T, tenantIDs [tenants]string) (*adapter.Adapter, string, *blockedWriteGate) {
	t.Helper()
	transport, err := adapter.New(adapter.Config{
		Authenticate: func(_ context.Context, token string) (adapter.Subject, error) {
			if !slices.Contains(tenantIDs[:], token) {
				return adapter.Subject{}, errors.New("unknown synthetic tenant")
			}
			return adapter.Subject{TenantID: token, UserID: "local-fixture-peer", ExpiresAt: time.Now().Add(time.Minute)}, nil
		},
		AuthorizeSubscribe: func(_ context.Context, actor adapter.Subject, key channel.WorldChannelKey) error {
			if key.Tenant().String() != actor.TenantID || key.Channel().String() != "general" {
				return errors.New("synthetic scope denied")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		clean, cancel := context.WithTimeout(context.Background(), connectionDeadline)
		defer cancel()
		if stopErr := transport.Shutdown(clean); stopErr != nil {
			t.Errorf("transport shutdown: %v", stopErr)
		}
	})
	socket, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	barrier := &blockedWriteGate{entered: make(chan struct{}), release: make(chan struct{})}
	server := &http.Server{Handler: transport, ReadHeaderTimeout: connectionDeadline}
	done := make(chan error, 1)
	go func() { done <- server.Serve(&blockedWriteListener{Listener: socket, ctx: ctx, gate: barrier}) }()
	t.Cleanup(func() {
		clean, cancel := context.WithTimeout(context.Background(), connectionDeadline)
		defer cancel()
		if stopErr := server.Shutdown(clean); stopErr != nil {
			t.Errorf("HTTP shutdown: %v", stopErr)
		}
		select {
		case serveErr := <-done:
			if !errors.Is(serveErr, http.ErrServerClosed) {
				t.Errorf("HTTP serve: %v", serveErr)
			}
		case <-clean.Done():
			t.Error("HTTP listener did not stop")
		}
	})
	return transport, "ws://" + socket.Addr().String(), barrier
}
