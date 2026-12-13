package dynamo

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	realtime "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

type ownedGroupSocket struct {
	publish        func(string)
	expectBefore   func(string)
	waitForRemoval func()
	assertFenced   func()
}

func openOwnedGroupSocket(t *testing.T, ctx context.Context, authority *SessionAuthority, sessions *identity.ProtectedSessions, credential string,
	actor identity.ProtectedActor, route channel.RoutingKey, provider *ProtectedGroupSubscription, broker *valkey.ProtectedLoopback) ownedGroupSocket {
	t.Helper()
	registry, err := authority.NewReadOnlyLocalRegistry(actor.Tenant, sessionregistry.Config{
		GlobalLimit: 4, PerUserLimit: 2, ConcurrentNotify: 1, Timeout: time.Second,
		RetryDelay: time.Second, FreshnessLease: 10 * time.Second, Now: time.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	control, _ := channel.NewWorldChannelKey(actor.Tenant, actor.World, route.ID())
	controlTopic, _ := realtime.WorldTopic(control)
	group, err := realtime.NewOwnedGroup(route, provider.Authorize, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := realtime.New(realtime.Config{ProtectedWorld: &realtime.ProtectedWorldConfig{
		Admit: func() (context.Context, func(), bool) { return ctx, func() {}, ctx.Err() == nil },
		Bind:  sessions.Bind, LocalRegistry: registry, OwnedGroup: group, LocalBroker: broker,
		Authorize: func(_ context.Context, who identity.ProtectedActor, key channel.WorldChannelKey) error {
			if who != actor || key != control {
				return identity.ErrUnauthenticated
			}
			return nil
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		shutdown, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		if err := adapter.Shutdown(shutdown); err != nil {
			t.Error(err)
		}
	})
	server := httptest.NewTLSServer(adapter)
	t.Cleanup(server.Close)
	token, _, err := sessions.Exchange(ctx, credential, actor.Character)
	if err != nil {
		t.Fatal(err)
	}
	config := server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	config.MinVersion = tls.VersionTLS13
	dialer := websocket.Dialer{HandshakeTimeout: time.Second, TLSClientConfig: config, Subprotocols: []string{"centrifuge-json"}}
	conn, _, err := dialer.DialContext(ctx, "wss"+strings.TrimPrefix(server.URL, "https"), nil)
	if err != nil {
		t.Fatal("owned typed WSS did not connect", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	read := func() *protocol.Reply {
		t.Helper()
		if conn.SetReadDeadline(time.Now().Add(time.Second)) != nil {
			t.Fatal("could not bound native group read")
		}
		kind, wire, err := conn.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			t.Fatal("owned group socket did not return a native frame", err)
		}
		reply, err := protocol.NewJSONReplyDecoder(wire).Decode()
		if err != nil || reply == nil {
			t.Fatal("invalid native group reply", err)
		}
		return reply
	}
	command := func(c *protocol.Command) *protocol.Reply {
		t.Helper()
		wire, err := protocol.NewJSONCommandEncoder().Encode(c)
		if err != nil || conn.WriteMessage(websocket.TextMessage, wire) != nil {
			t.Fatal("could not write native group command")
		}
		reply := read()
		if reply.Id != c.Id {
			t.Fatal("unexpected frame before native command reply")
		}
		return reply
	}
	if reply := command(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: token.Reveal()}}); reply.Error != nil || reply.Connect == nil {
		t.Fatal("Cognito actor could not open the protected socket")
	}
	if reply := command(&protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: group.Topic()}}); reply.Error != nil || reply.Subscribe == nil {
		t.Fatal("current durable Guild did not admit the native actor")
	}
	if reply := command(&protocol.Command{Id: 3, Subscribe: &protocol.SubscribeRequest{Channel: group.Topic() + "-foreign"}}); reply.Error == nil {
		t.Fatal("the owned fixture admitted an unrelated topic")
	}
	var baseline uint64
	return ownedGroupSocket{
		publish: func(body string) {
			t.Helper()
			if err := adapter.PublishOwnedGroup(ctx, group, []byte(body)); err != nil {
				t.Fatal(err)
			}
		},
		expectBefore: func(body string) {
			t.Helper()
			reply := read()
			if reply.Push == nil || reply.Push.Channel != group.Topic() || reply.Push.Pub == nil || string(reply.Push.Pub.Data) != body {
				t.Fatal("the pre-removal publication was not delivered")
			}
		},
		waitForRemoval: func() {
			t.Helper()
			observed, stop := context.WithTimeout(ctx, 2*time.Second)
			defer stop()
			recheck := time.NewTicker(10 * time.Millisecond)
			defer recheck.Stop()
			for group.ObservedRemovals() == 0 {
				select {
				case <-observed.Done():
					t.Fatal("the owned DynamoDB recheck did not observe the removal")
				case <-recheck.C:
				}
			}
			baseline = group.FencedWrites()
		},
		assertFenced: func() {
			t.Helper()
			probe, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			tick := time.NewTicker(10 * time.Millisecond)
			defer tick.Stop()
			for group.FencedWrites() == baseline {
				select {
				case <-probe.Done():
					t.Fatal("did not witness actual native transport dequeue denial")
				case <-tick.C:
				}
			}
			if reply := command(&protocol.Command{Id: 4, Subscribe: &protocol.SubscribeRequest{Channel: controlTopic}}); reply.Error != nil || reply.Subscribe == nil {
				t.Fatal("group removal must preserve the original World socket")
			}
		},
	}
}
