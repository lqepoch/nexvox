package centrifuge_test

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/gorilla/websocket"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/platform/standalone"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

func TestValkeyThroughStandaloneApplication(t *testing.T) {
	path := os.Getenv("NEXVOX_VALKEY_SERVER")
	if path == "" {
		t.Skip("set NEXVOX_VALKEY_SERVER to an official local valkey-server")
	}
	address, password, stopValkey := startValkeyCompositionFixture(t, path)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	broker := valkey.Config{
		Mode: valkey.Standalone, Endpoints: []string{address}, Namespace: "nexvox-compose",
		AllowInsecureLoopback: true, ConnectTimeout: 500 * time.Millisecond, IOTimeout: 500 * time.Millisecond,
		AuthCredentials: func(upstream.RedisAuthCredentialsContext) (upstream.RedisAuthCredentials, error) {
			return upstream.RedisAuthCredentials{Username: "default", Password: password}, nil
		},
	}
	host := standalone.Config{ListenAddress: "127.0.0.1:0", DrainTimeout: 3 * time.Second}
	policy := adapter.Config{
		Authenticate: func(_ context.Context, token string) (adapter.Subject, error) {
			if token != "tenant-a" && token != "tenant-b" {
				return adapter.Subject{}, errors.New("unverified fixture token")
			}
			return adapter.Subject{TenantID: token, UserID: "shared-alias-user", ExpiresAt: time.Now().Add(time.Minute)}, nil
		},
		AuthorizeSubscribe: func(_ context.Context, _ adapter.Subject, topic channel.WorldChannelKey) error {
			if topic.Channel().String() != "general" {
				return errors.New("disallowed channel")
			}
			return nil
		},
		AttachBroker: adapter.WithValkey(broker),
	}

	publisher := startCompositionHost(t, ctx, host, policy)
	subscriber := startCompositionHost(t, ctx, host, policy)
	keyA, topicA := compositionChannel(t, "tenant-a")
	keyB, topicB := compositionChannel(t, "tenant-b")
	peerA := openCompositionPeer(t, ctx, subscriber)
	peerB := openCompositionPeer(t, ctx, subscriber)

	compositionCommand(t, peerA, 1, "connect", map[string]string{"token": "tenant-a"}, true)
	compositionCommand(t, peerB, 1, "connect", map[string]string{"token": "tenant-b"}, true)
	compositionCommand(t, peerA, 2, "subscribe", map[string]string{"channel": topicB}, false)
	compositionCommand(t, peerB, 2, "subscribe", map[string]string{"channel": topicA}, false)
	compositionCommand(t, peerA, 3, "subscribe", map[string]string{"channel": topicA}, true)
	compositionCommand(t, peerB, 3, "subscribe", map[string]string{"channel": topicB}, true)
	// A later command on each socket fences the broker's synchronous
	// subscribe setup; the ACK alone does not fence offsetless publications.
	// 每个套接字的后续命令确保同步订阅初始化结束；订阅确认不能保证无偏移消息已可投递。
	compositionCommand(t, peerA, 4, "publish", map[string]string{"channel": topicA, "data": "wire publication"}, false)
	compositionCommand(t, peerB, 4, "publish", map[string]string{"channel": topicB, "data": "wire publication"}, false)
	witnessCompositionReadiness(ctx, t, publisher, peerA, keyA, topicA, peerB, keyB, topicB)

	payloadB := []byte(`{"from":"host-a","tenant":"b"}`)
	if err := publisher.Publish(ctx, keyB, payloadB); err != nil {
		t.Fatal(err)
	}
	compositionPush(t, peerB, topicB, payloadB)
	payloadA := []byte(`{"from":"host-a","tenant":"a"}`)
	if err := publisher.Publish(ctx, keyA, payloadA); err != nil {
		t.Fatal(err)
	}
	compositionPush(t, peerA, topicA, payloadA)
	endB := []byte(`{"from":"host-a","tenant":"b","end":true}`)
	if err := publisher.Publish(ctx, keyB, endB); err != nil {
		t.Fatal(err)
	}
	compositionPush(t, peerB, topicB, endB)

	stopValkey()
	if err := publisher.Publish(ctx, keyA, []byte(`{"during":"outage"}`)); err == nil {
		t.Fatal("Valkey outage fell back to local memory")
	}
	unavailable, err := standalone.Start(ctx, host, policy)
	if unavailable != nil || err == nil {
		if unavailable != nil {
			cancel()
			_ = unavailable.Wait()
		}
		t.Fatal("application started without its explicitly selected broker")
	}
}

func witnessCompositionReadiness(ctx context.Context, t *testing.T, publisher *standalone.Server,
	peerA *websocket.Conn, keyA channel.WorldChannelKey, topicA string,
	peerB *websocket.Conn, keyB channel.WorldChannelKey, topicB string,
) {
	t.Helper()
	// These are unmeasured, single-attempt witnesses from the opposite host.
	// Exact topic and body checks reject foreign, old or unknown publications.
	// 这些跨主机探测只发一次且不计入实测；严格核对主题和正文，拒绝跨租户、旧消息或未知消息。
	readyCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	key := hex.EncodeToString(nonce[:])
	a := []byte(`{"readiness":"` + key + `:a"}`)
	b := []byte(`{"readiness":"` + key + `:b"}`)
	if err := publisher.Publish(readyCtx, keyA, a); err != nil {
		t.Fatalf("publish tenant A readiness: %v", err)
	}
	if err := publisher.Publish(readyCtx, keyB, b); err != nil {
		t.Fatalf("publish tenant B readiness: %v", err)
	}
	for _, witness := range []struct {
		peer  *websocket.Conn
		topic string
		data  []byte
	}{{peerA, topicA, a}, {peerB, topicB, b}} {
		deadline, _ := readyCtx.Deadline()
		if err := witness.peer.SetReadDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		var frame compositionFrame
		if err := witness.peer.ReadJSON(&frame); err != nil || frame.ID != 0 || frame.Error != nil ||
			frame.Push == nil || frame.Push.Channel != witness.topic || string(frame.Push.Pub.Data) != string(witness.data) {
			t.Fatalf("expected only exact opposite-node readiness for %s, got %+v: %v", witness.topic, frame, err)
		}
	}
}

func startCompositionHost(t *testing.T, parent context.Context, cfg standalone.Config, policy adapter.Config) *standalone.Server {
	t.Helper()
	ctx, cancel := context.WithCancel(parent)
	s, err := standalone.Start(ctx, cfg, policy)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		if err := s.Wait(); err != nil {
			t.Errorf("standalone shutdown: %v", err)
		}
	})
	return s
}

func compositionChannel(t *testing.T, name string) (channel.WorldChannelKey, string) {
	t.Helper()
	tenant, err := channel.ParseTenantID(name)
	if err != nil {
		t.Fatal(err)
	}
	world, err := channel.ParseWorldID("shared-world")
	if err != nil {
		t.Fatal(err)
	}
	room, err := channel.ParseChannelID("general")
	if err != nil {
		t.Fatal(err)
	}
	key, err := channel.NewWorldChannelKey(tenant, world, room)
	if err != nil {
		t.Fatal(err)
	}
	topic, err := adapter.WorldTopic(key)
	if err != nil {
		t.Fatal(err)
	}
	return key, topic
}

type compositionFrame struct {
	ID    int
	Error *struct{ Code uint32 }
	Push  *struct {
		Channel string
		Pub     struct{ Data json.RawMessage }
	}
}

func openCompositionPeer(t *testing.T, ctx context.Context, s *standalone.Server) *websocket.Conn {
	t.Helper()
	d := websocket.Dialer{HandshakeTimeout: time.Second}
	conn, _, err := d.DialContext(ctx, "ws://"+s.Addr().String()+standalone.WebSocketPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	conn.SetReadLimit(64 * 1024)
	return conn
}

func compositionCommand(t *testing.T, c *websocket.Conn, id int, command string, payload map[string]string, allow bool) {
	t.Helper()
	if err := c.WriteJSON(map[string]any{"id": id, command: payload}); err != nil {
		t.Fatal(err)
	}
	reply := readCompositionFrame(t, c)
	if reply.ID != id || (reply.Error == nil) != allow || (!allow && reply.Error.Code != upstream.ErrorPermissionDenied.Code) {
		t.Fatalf("%s: unexpected reply %+v", command, reply)
	}
}

func compositionPush(t *testing.T, c *websocket.Conn, topic string, data []byte) {
	t.Helper()
	reply := readCompositionFrame(t, c)
	if reply.Push == nil || reply.Push.Channel != topic || string(reply.Push.Pub.Data) != string(data) {
		t.Fatalf("expected only %s on %s, got %+v", data, topic, reply.Push)
	}
}

func readCompositionFrame(t *testing.T, c *websocket.Conn) compositionFrame {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var f compositionFrame
	if err := c.ReadJSON(&f); err != nil {
		t.Fatal(err)
	}
	return f
}

func startValkeyCompositionFixture(t *testing.T, path string) (string, string, func()) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		listener.Close()
		t.Fatal(err)
	}
	var entropy [24]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		listener.Close()
		t.Fatal(err)
	}
	password := hex.EncodeToString(entropy[:])
	cmd := exec.Command(path, "--bind", "127.0.0.1", "--protected-mode", "yes", "--port", port,
		"--requirepass", password, "--appendonly", "no", "--save", "", "--dir", t.TempDir())
	out, err := cmd.StdoutPipe()
	if err != nil {
		listener.Close()
		t.Fatal(err)
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{}, 1)
	exited := make(chan struct{})
	go func() {
		s := bufio.NewScanner(out)
		for s.Scan() {
			if strings.Contains(s.Text(), "Ready to accept connections") {
				select {
				case ready <- struct{}{}:
				default:
				}
			}
		}
		_ = cmd.Wait()
		close(exited)
	}()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			_ = cmd.Process.Kill()
			select {
			case <-exited:
			case <-time.After(2 * time.Second):
				t.Error("Valkey process did not stop")
			}
		})
	}
	t.Cleanup(stop)
	select {
	case <-ready:
	case <-exited:
		t.Fatal("Valkey process exited before it was ready")
	case <-time.After(4 * time.Second):
		t.Fatal("Valkey process did not report readiness")
	}
	return address, password, stop
}
