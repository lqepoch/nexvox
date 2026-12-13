package broker_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/lqepoch/nexvox/internal/infrastructure/dynamo"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

func TestOwnedWorldRevisionThroughNativeValkeyBroker(t *testing.T) {
	for _, codec := range []brokerWire{brokerJSON, brokerProtobuf} {
		t.Run(codec.name, func(t *testing.T) { verifyOwnedWorldRevision(t, codec) })
	}
}

func verifyOwnedWorldRevision(t *testing.T, codec brokerWire) {
	bin := os.Getenv("NEXVOX_DYNAMO_VALKEY_SERVER")
	if bin == "" || os.Getenv(localfixture.AWSEmulatorDirEnv) == "" || os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires owned official AWS Emulator and Valkey")
	}
	ctx, stop := context.WithTimeout(t.Context(), 14*time.Second)
	defer stop()
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	table := localfixture.Table(t, ctx, client)
	route, legacy := fixtureChannel(t, aTenant)
	owner, err := dynamo.NewProtectedWorldGrantOwner(table, route, dynamo.WorldGrantSubscribe, client)
	if err != nil {
		t.Fatal(err)
	}
	ownedReader, closeReader, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeReader)
	audience, err := dynamo.NewProtectedWorldSubscription(table, ownedReader)
	if err != nil {
		t.Fatal(err)
	}
	topic := func(revision uint64) string { return fmt.Sprintf("protected:%s:r%d", legacy, revision) }
	type audienceLease struct {
		revision uint64
		until    time.Time
	}
	var installed atomic.Pointer[audienceLease]
	current := func() uint64 {
		lease := installed.Load()
		if lease == nil || !time.Now().Before(lease.until) {
			return 0
		}
		return lease.revision
	}
	change := func(expected uint64, enable bool) uint64 {
		t.Helper()
		v, err := owner.Set(ctx, expected, enable)
		if err != nil || v != expected+1 {
			t.Fatal("could not confirm the owned DynamoDB grant transition", err)
		}
		// The receiving node uses a separate strong read, not the mutation response.
		// 接收节点独立进行强一致读取，不使用变更响应作为授权。
		observed, err := audience.Observe(ctx, route)
		if err != nil || observed.Revision != v || observed.Enabled != enable || observed.Started.IsZero() {
			installed.Store(nil)
			t.Fatal("receiver did not observe the exact current DynamoDB grant", err)
		}
		if !observed.Enabled {
			installed.Store(nil)
		} else {
			installed.Store(&audienceLease{observed.Revision, observed.Started.Add(3 * time.Second)})
		}
		return observed.Revision
	}
	first := change(0, true)
	address, password := ownFixtureEndpoint(t)
	_ = launchFixtureBroker(ctx, t, bin, address, password)
	cfg := valkey.Config{
		Mode: valkey.Standalone, Namespace: "owned-protected-epochs", Endpoints: []string{address}, AllowInsecureLoopback: true,
		ConnectTimeout: 500 * time.Millisecond, IOTimeout: 500 * time.Millisecond,
		AuthCredentials: func(upstream.RedisAuthCredentialsContext) (upstream.RedisAuthCredentials, error) {
			return upstream.RedisAuthCredentials{Username: "default", Password: password}, nil
		},
	}
	newNode := func(recordChannel bool) (*upstream.Node, func()) {
		t.Helper()
		metrics := upstream.MetricsConfig{RegistererGatherer: prometheus.NewRegistry()}
		if recordChannel {
			// In the pinned release queue channel metadata is populated only when this callback is set.
			// 锁定版本只有设置此回调后才保留队列的频道元数据。
			metrics.GetChannelNamespaceLabel = func(name string) string {
				if strings.HasPrefix(name, "protected:") {
					return "protected-world"
				}
				return "legacy-world"
			}
		}
		node, err := upstream.New(upstream.Config{Metrics: metrics})
		if err != nil {
			t.Fatal(err)
		}
		release, err := valkey.Attach(node, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := node.Shutdown(stopCtx); err != nil {
				t.Error(err)
			}
			release()
		})
		return node, func() {
			if err := node.Run(); err != nil {
				t.Fatal(err)
			}
		}
	}
	producer, runProducer := newNode(false)
	receiver, runReceiver := newNode(true)

	blocked := make(chan string, 4)
	receiver.OnTransportWrite(func(_ *upstream.Client, event upstream.TransportWriteEvent) bool {
		if event.FrameType != protocol.FrameTypePushPublication {
			return true
		}
		if event.Channel == legacy {
			return true
		}
		v := current()
		if v > 0 && event.Channel == topic(v) {
			return true
		}
		select {
		case blocked <- event.Channel:
		default:
		}
		return false
	})
	receiver.OnConnecting(func(_ context.Context, e upstream.ConnectEvent) (upstream.ConnectReply, error) {
		if e.Token != "owned-old" && e.Token != "owned-fresh" && e.Token != "owned-ordinary" {
			return upstream.ConnectReply{}, upstream.ErrorPermissionDenied
		}
		return upstream.ConnectReply{Credentials: &upstream.Credentials{UserID: e.Token}}, nil
	})
	receiver.OnConnect(func(c *upstream.Client) {
		c.OnSubscribe(func(e upstream.SubscribeEvent, reply upstream.SubscribeCallback) {
			v := current()
			if c.UserID() == "owned-ordinary" && e.Channel == legacy ||
				c.UserID() != "owned-ordinary" && v > 0 && e.Channel == topic(v) {
				reply(upstream.SubscribeReply{}, nil)
				return
			}
			reply(upstream.SubscribeReply{}, upstream.ErrorPermissionDenied)
		})
		c.OnRPC(func(_ upstream.RPCEvent, reply upstream.RPCCallback) { reply(upstream.RPCReply{}, nil) })
	})
	runProducer()
	runReceiver()
	https := httptest.NewTLSServer(upstream.NewWebsocketHandler(receiver, upstream.WebsocketConfig{}))
	t.Cleanup(https.Close)
	open := func(auth string) *appPeer {
		t.Helper()
		tlsConfig := https.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
		tlsConfig.MinVersion = tls.VersionTLS13
		dial := websocket.Dialer{TLSClientConfig: tlsConfig,
			HandshakeTimeout: time.Second, Subprotocols: []string{"centrifuge-" + codec.name}}
		c, _, err := dial.DialContext(ctx, "wss"+strings.TrimPrefix(https.URL, "https"), nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		p := &appPeer{conn: c, wire: codec}
		if r := p.command(ctx, t, &protocol.Command{Connect: &protocol.ConnectRequest{Token: auth}}); r.Error != nil || r.Connect == nil {
			t.Fatal("owned client could not connect")
		}
		return p
	}
	send := func(ch, marker string) {
		t.Helper()
		if _, err := producer.Publish(ch, []byte(fmt.Sprintf("%q", marker))); err != nil {
			t.Fatal("native broker did not accept the owned probe", err)
		}
	}
	deny := func(chExpected string) {
		t.Helper()
		select {
		case ch := <-blocked:
			if ch != chExpected {
				t.Fatal("wrong topic reached the final transport fence")
			}
		case <-ctx.Done():
			t.Fatal("old subscription probe never reached the receiver")
		}
	}
	old, ordinary := open("owned-old"), open("owned-ordinary")
	old.subscribe(ctx, t, topic(first), true, nil)
	old.subscribe(ctx, t, legacy, false, nil)
	ordinary.subscribe(ctx, t, legacy, true, nil)
	ordinary.subscribe(ctx, t, topic(first), false, nil)
	send(topic(first), "protected-before")
	old.expect(ctx, t, topic(first), "protected-before")
	send(legacy, "ordinary-before")
	ordinary.expect(ctx, t, legacy, "ordinary-before")

	revoked := change(first, false)
	send(topic(first), "protected-after-revoke")
	deny(topic(first))
	old.command(ctx, t, &protocol.Command{Rpc: &protocol.RPCRequest{Method: "alive"}})
	reopened := change(revoked, true)
	fresh := open("owned-fresh")
	fresh.subscribe(ctx, t, topic(first), false, nil)
	fresh.subscribe(ctx, t, topic(reopened), true, nil)
	send(topic(first), "protected-late-old")
	deny(topic(first))
	send(topic(reopened), "protected-new")
	fresh.expect(ctx, t, topic(reopened), "protected-new")
	deadline := time.Now().Add(30 * time.Millisecond)
	installed.Store(&audienceLease{reopened, deadline})
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	send(topic(reopened), "protected-expired")
	deny(topic(reopened))
	fresh.command(ctx, t, &protocol.Command{Rpc: &protocol.RPCRequest{Method: "alive"}})
	old.command(ctx, t, &protocol.Command{Rpc: &protocol.RPCRequest{Method: "alive"}})
	send(legacy, "ordinary-after")
	ordinary.expect(ctx, t, legacy, "ordinary-after")
}
