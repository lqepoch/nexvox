// Package broker_test verifies broker restart behavior through the actual loopback application.
// Package broker_test 通过真实回环应用验证中间件重启行为。
package broker_test

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/platform/standalone"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

const (
	aTenant = "restart-a"
	bTenant = "restart-b"
)

func TestAppBrokerColdRestart(t *testing.T) {
	bin := os.Getenv("NEXVOX_VALKEY_SERVER")
	if bin == "" {
		t.Skip("set NEXVOX_VALKEY_SERVER to an official local valkey-server")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 14*time.Second)
	defer cancel()
	address, password := ownFixtureEndpoint(t)
	first := launchFixtureBroker(ctx, t, bin, address, password)
	policy := fixturePolicy(address, password)
	pub := fixtureHost(ctx, t, policy)
	recv := fixtureHost(ctx, t, policy)
	keyA, topicA := fixtureChannel(t, aTenant)
	keyB, topicB := fixtureChannel(t, bTenant)

	a := fixturePeer(ctx, t, recv, aTenant)
	b := fixturePeer(ctx, t, recv, bTenant)
	reverse := fixturePeer(ctx, t, pub, aTenant)
	a.subscribe(ctx, t, topicB, false, nil)
	b.subscribe(ctx, t, topicA, false, nil)
	reverse.subscribe(ctx, t, topicB, false, nil)
	a.subscribe(ctx, t, topicA, true, nil)
	b.subscribe(ctx, t, topicB, true, nil)
	reverse.subscribe(ctx, t, topicA, true, nil)
	sendFixturePublication(ctx, t, pub, keyA, "healthy:a")
	a.expect(ctx, t, topicA, "healthy:a")
	reverse.expect(ctx, t, topicA, "healthy:a")
	sendFixturePublication(ctx, t, recv, keyA, "healthy:reverse")
	reverse.expect(ctx, t, topicA, "healthy:reverse")
	a.expect(ctx, t, topicA, "healthy:reverse")
	sendFixturePublication(ctx, t, pub, keyB, "healthy:b")
	b.expect(ctx, t, topicB, "healthy:b")

	if err := a.conn.Close(); err != nil {
		t.Fatal(err)
	}
	stopStart := time.Now()
	first.stop(t)
	if err := pub.Publish(ctx, keyB, []byte(`"outage:must-not-be-delivered"`)); err == nil {
		t.Fatal("broker outage was silently accepted or routed to memory")
	}
	detected := time.Since(stopStart)

	restartStart := time.Now()
	_ = launchFixtureBroker(ctx, t, bin, address, password)
	processReady := time.Since(restartStart)
	resumed := awaitExistingSocket(ctx, t, pub, keyB, topicB, b, "probe:forward:")
	resumeDelay := resumed.Sub(restartStart)
	// Different topics prove both nodes re-established their inbound broker subscription
	// without assuming they reconnect simultaneously or accepting a same-node shortcut.
	// 使用不同主题证明两节点均恢复中间件订阅，不假定同步重连，也不接受同节点捷径。
	reverseAt := awaitExistingSocket(ctx, t, recv, keyA, topicA, reverse, "probe:reverse:")
	reverseDelay := reverseAt.Sub(restartStart)
	if err := reverse.conn.Close(); err != nil {
		t.Fatal(err)
	}

	reconnectStart := time.Now()
	newA := fixturePeer(ctx, t, recv, aTenant)
	newA.subscribe(ctx, t, topicB, false, nil)
	stale := &protocol.SubscribeRequest{Channel: topicA, Recover: true, Epoch: "invalid-old-epoch", Offset: 71}
	result := newA.subscribe(ctx, t, topicA, true, stale)
	if result.Recoverable || result.Recovered || len(result.Publications) != 0 {
		t.Fatalf("application advertised unsupported recovery or replayed old data: %v", result)
	}
	reconnected := time.Since(reconnectStart)

	sendFixturePublication(ctx, t, pub, keyA, "after:a")
	newA.expect(ctx, t, topicA, "after:a")
	sendFixturePublication(ctx, t, pub, keyB, "after:b")
	expectFixtureAfterForwardProbes(ctx, t, b, topicB, "after:b")
	// The trailing A publication catches a foreign B payload after the first A reply.
	// 尾部 A 消息用于检查第一次 A 回复后是否误收到 B 消息。
	sendFixturePublication(ctx, t, pub, keyA, "after:a:end")
	newA.expect(ctx, t, topicA, "after:a:end")

	t.Logf("local Valkey cold restart: outage write rejection after stop began=%s, process ready after restart requested=%s, existing sockets cross-node forward/reverse delivery resumed=%s/%s, fresh socket authenticated and bound=%s; no replay; RPO not measured",
		detected, processReady, resumeDelay, reverseDelay, reconnected)
}

func expectFixtureAfterForwardProbes(ctx context.Context, t *testing.T, peer *appPeer, topic, want string) {
	t.Helper()
	// A probe sent just before the reader reports success may still be queued.
	// 读取端报告成功前刚发送的探测可能仍在排队。
	for skipped := 0; skipped <= 48; skipped++ {
		reply, err := peer.next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		data, err := dataOf(reply, topic)
		if err != nil {
			t.Fatal(err)
		}
		if data == want {
			return
		}
		suffix, ok := strings.CutPrefix(data, "probe:forward:")
		sequence, parseErr := strconv.Atoi(suffix)
		if !ok || parseErr != nil || sequence < 1 || sequence > 48 {
			t.Fatalf("unexpected data before post-restart marker: %q", data)
		}
	}
	t.Fatal("post-restart marker did not arrive within the probe bound")
}

func awaitExistingSocket(ctx context.Context, t *testing.T, pub *standalone.Server, key channel.WorldChannelKey, topic string, peer *appPeer, prefix string) time.Time {
	t.Helper()
	probeCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	type observation struct {
		at  time.Time
		err error
	}
	result := make(chan observation, 1)
	go func() {
		// Read once across bounded probe retries; a Gorilla read timeout is terminal.
		// 在限定探测重试期间一次读取；Gorilla 读取超时不可继续读同一连接。
		got, err := peer.next(probeCtx)
		if err == nil {
			value, readErr := dataOf(got, topic)
			if readErr != nil || !strings.HasPrefix(value, prefix) {
				err = fmt.Errorf("unexpected post-restart data %q: %v", value, readErr)
			}
		}
		result <- observation{at: time.Now(), err: err}
	}()
	ticker := time.NewTicker(125 * time.Millisecond)
	defer ticker.Stop()
	for probe := 1; ; probe++ {
		data, _ := json.Marshal(prefix + strconv.Itoa(probe))
		_ = pub.Publish(probeCtx, key, data)
		select {
		case observed := <-result:
			if observed.err != nil {
				t.Fatalf("existing WebSocket did not resume across broker restart: %v", observed.err)
			}
			return observed.at
		case <-probeCtx.Done():
			_ = peer.conn.Close()
			<-result
			t.Fatalf("broker reconnect timed out: %v", probeCtx.Err())
			return time.Time{}
		case <-ticker.C:
		}
	}
}

func fixturePolicy(address, password string) adapter.Config {
	broker := valkey.Config{
		Mode: valkey.Standalone, Namespace: "restart-proof", Endpoints: []string{address},
		AllowInsecureLoopback: true, ConnectTimeout: 500 * time.Millisecond, IOTimeout: 500 * time.Millisecond,
		AuthCredentials: func(upstream.RedisAuthCredentialsContext) (upstream.RedisAuthCredentials, error) {
			return upstream.RedisAuthCredentials{Username: "default", Password: password}, nil
		},
	}
	return adapter.Config{
		AttachBroker: adapter.WithValkey(broker),
		Authenticate: func(_ context.Context, token string) (adapter.Subject, error) {
			if token != aTenant && token != bTenant {
				return adapter.Subject{}, errors.New("unknown fixture tenant")
			}
			return adapter.Subject{TenantID: token, UserID: "restart-peer", ExpiresAt: time.Now().Add(time.Minute)}, nil
		},
		AuthorizeSubscribe: func(_ context.Context, _ adapter.Subject, key channel.WorldChannelKey) error {
			if key.Channel().String() != "general" {
				return errors.New("fixture only permits general")
			}
			return nil
		},
	}
}

func fixtureHost(ctx context.Context, t *testing.T, policy adapter.Config) *standalone.Server {
	t.Helper()
	run, cancel := context.WithCancel(ctx)
	host, err := standalone.Start(run, standalone.Config{ListenAddress: "127.0.0.1:0", DrainTimeout: 3 * time.Second}, policy)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		if err := host.Wait(); err != nil {
			t.Error(err)
		}
	})
	return host
}

func fixtureChannel(t *testing.T, raw string) (channel.WorldChannelKey, string) {
	t.Helper()
	tenant, _ := channel.ParseTenantID(raw)
	world, _ := channel.ParseWorldID("local-fixture")
	room, _ := channel.ParseChannelID("general")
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

func sendFixturePublication(ctx context.Context, t *testing.T, host *standalone.Server, key channel.WorldChannelKey, text string) {
	t.Helper()
	data, err := json.Marshal(text)
	if err != nil {
		t.Fatal(err)
	}
	if err := host.Publish(ctx, key, data); err != nil {
		t.Fatal(err)
	}
}

type brokerWire struct {
	name   string
	kind   int
	encode protocol.CommandEncoder
	decode func([]byte) protocol.ReplyDecoder
}

var brokerJSON = brokerWire{"json", websocket.TextMessage, protocol.NewJSONCommandEncoder(), func(data []byte) protocol.ReplyDecoder {
	return protocol.NewJSONReplyDecoder(data)
}}

var brokerProtobuf = brokerWire{"protobuf", websocket.BinaryMessage, protocol.NewProtobufCommandEncoder(), func(data []byte) protocol.ReplyDecoder {
	return protocol.NewProtobufReplyDecoder(data)
}}

type appPeer struct {
	conn    *websocket.Conn
	nextID  uint32
	wire    brokerWire
	decoder protocol.ReplyDecoder
}

func (p *appPeer) codec() brokerWire {
	if p.wire.name == "" {
		return brokerJSON
	}
	return p.wire
}

func fixturePeer(ctx context.Context, t *testing.T, node *standalone.Server, who string) *appPeer {
	t.Helper()
	endpoint := node.Addr().String()
	dialer := websocket.Dialer{
		HandshakeTimeout: time.Second,
		Subprotocols:     []string{"centrifuge-json"},
		NetDialContext: func(ctx context.Context, network, dst string) (net.Conn, error) {
			if dst != endpoint {
				return nil, errors.New("fixture dial denied outside owned listener")
			}
			return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, network, dst)
		},
	}
	conn, _, err := dialer.DialContext(ctx, "ws://"+endpoint+standalone.WebSocketPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	conn.SetReadLimit(32 * 1024)
	p := &appPeer{conn: conn}
	if reply := p.command(ctx, t, &protocol.Command{Connect: &protocol.ConnectRequest{Token: who}}); reply.Error != nil || reply.Connect == nil {
		t.Fatalf("connect failed: %v", reply)
	}
	return p
}

func (p *appPeer) subscribe(ctx context.Context, t *testing.T, topic string, allowed bool, req *protocol.SubscribeRequest) *protocol.SubscribeResult {
	t.Helper()
	if req == nil {
		req = &protocol.SubscribeRequest{Channel: topic}
	}
	r := p.command(ctx, t, &protocol.Command{Subscribe: req})
	if allowed {
		if r.Error != nil || r.Subscribe == nil {
			t.Fatalf("authorized subscribe failed: %v", r)
		}
	} else if r.Error == nil || r.Error.Code != upstream.ErrorPermissionDenied.Code {
		t.Fatalf("foreign subscribe accepted or wrong error: %v", r)
	}
	return r.Subscribe
}

func (p *appPeer) command(ctx context.Context, t *testing.T, cmd *protocol.Command) *protocol.Reply {
	t.Helper()
	p.nextID++
	cmd.Id = p.nextID
	deadline, _ := ctx.Deadline()
	if err := p.conn.SetWriteDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	codec := p.codec()
	packet, err := codec.encode.Encode(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.conn.WriteMessage(codec.kind, packet); err != nil {
		t.Fatal(err)
	}
	reply, err := p.next(ctx)
	if err != nil || reply.Id != cmd.Id {
		t.Fatalf("wrong command reply: %v %v", reply, err)
	}
	return reply
}

func (p *appPeer) next(ctx context.Context) (*protocol.Reply, error) {
	deadline, _ := ctx.Deadline()
	if err := p.conn.SetReadDeadline(deadline); err != nil {
		return nil, err
	}
	for {
		if p.decoder != nil {
			if reply, err := p.decoder.Decode(); !errors.Is(err, io.EOF) {
				return reply, err
			}
		}
		kind, packet, err := p.conn.ReadMessage()
		if err != nil {
			return nil, err
		}
		codec := p.codec()
		if kind != codec.kind {
			return nil, errors.New("unexpected websocket frame type")
		}
		p.decoder = codec.decode(packet)
	}
}

func dataOf(reply *protocol.Reply, topic string) (string, error) {
	if reply.Id != 0 || reply.Error != nil || reply.Push == nil || reply.Push.Channel != topic || reply.Push.Pub == nil {
		return "", fmt.Errorf("unexpected or foreign push: %v", reply)
	}
	var s string
	err := json.Unmarshal(reply.Push.Pub.Data, &s)
	return s, err
}

func (p *appPeer) expect(ctx context.Context, t *testing.T, topic, data string) {
	t.Helper()
	for {
		r, err := p.next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got, err := dataOf(r, topic)
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(got, "probe:") && topic == "world:"+bTenant+":local-fixture:general" {
			continue
		}
		if got != data {
			t.Fatalf("unexpected/replayed value %q, want %q", got, data)
		}
		return
	}
}

type fixtureBroker struct {
	*exec.Cmd
	done chan struct{}
	once sync.Once
}

func ownFixtureEndpoint(t *testing.T) (string, string) {
	t.Helper()
	socket, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := socket.Addr().String()
	if err := socket.Close(); err != nil {
		t.Fatal(err)
	}
	var entropy [24]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		t.Fatal(err)
	}
	return address, hex.EncodeToString(entropy[:])
}

func launchFixtureBroker(ctx context.Context, t *testing.T, bin, address, password string) *fixtureBroker {
	t.Helper()
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, bin, "--bind", "127.0.0.1", "--protected-mode", "yes", "--port", port,
		"--requirepass", password, "--appendonly", "no", "--save", "", "--dir", t.TempDir())
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	proc := &fixtureBroker{Cmd: cmd, done: make(chan struct{})}
	t.Cleanup(func() { proc.stop(t) })
	ready := make(chan struct{}, 1)
	go func() {
		scan := bufio.NewScanner(out)
		for scan.Scan() {
			if strings.Contains(scan.Text(), "Ready to accept connections") {
				select {
				case ready <- struct{}{}:
				default:
				}
			}
		}
		_ = cmd.Wait()
		close(proc.done)
	}()
	select {
	case <-ready:
	case <-proc.done:
		t.Fatal("fixture Valkey exited before readiness")
	case <-time.After(3 * time.Second):
		t.Fatal("fixture Valkey readiness timed out")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return proc
}

func (p *fixtureBroker) stop(t *testing.T) {
	t.Helper()
	p.once.Do(func() {
		_ = p.Process.Kill()
		select {
		case <-p.done:
		case <-time.After(2 * time.Second):
			t.Error("fixture Valkey did not exit")
		}
	})
}
