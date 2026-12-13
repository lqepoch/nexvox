package dynamo

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/publication"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	realtime "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

const ownedRenewedGroupLease = 900 * time.Millisecond

type ownedGroupSocket struct {
	publish        func(string)
	expectBefore   func(string)
	waitForRemoval func()
	assertFenced   func()
	publishWorld   func(string, string)
	expectWorld    func(string, string)
	sendPlayer     func(channel.RoutingKey, string) (message.ID, error)
	expectPlayer   func(message.ID, string)
}

func openOwnedGroupSocket(t *testing.T, ctx context.Context, authority *SessionAuthority, sessions *identity.ProtectedSessions, credential string,
	actor identity.ProtectedActor, route channel.RoutingKey, provider *ProtectedGroupSubscription, worldAuthority *ProtectedWorldSubscription, broker *valkey.ProtectedLoopback) ownedGroupSocket {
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
	var audience *worldruntime.AudienceOwner
	authorize := func(_ context.Context, who identity.ProtectedActor, key channel.WorldChannelKey) error {
		if who != actor || key != control {
			return identity.ErrUnauthenticated
		}
		return nil
	}
	if worldAuthority != nil {
		life, stop := context.WithCancel(ctx)
		audience, err = worldruntime.StartAudience(life, control, worldAuthority.Observe,
			worldruntime.AudienceConfig{Refresh: 100 * time.Millisecond, Timeout: 200 * time.Millisecond, Lease: 800 * time.Millisecond})
		if err != nil {
			stop()
			t.Fatal(err)
		}
		t.Cleanup(func() {
			stop()
			select {
			case <-audience.Done():
			case <-time.After(time.Second):
				t.Error("World audience reader did not stop")
			}
		})
		ready, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for audience.Revision(control) != 1 {
			select {
			case <-ready.Done():
				t.Fatal("independent signed World audience did not become current")
			case <-tick.C:
			}
		}
		controlTopic, err = worldruntime.AudienceTopic(control, 1)
		if err != nil {
			t.Fatal(err)
		}
		authorize = worldAuthority.Authorize
	}
	var group *realtime.OwnedGroup
	if audience == nil {
		group, err = realtime.NewOwnedGroup(route, provider.Observe, 5*time.Second)
	} else {
		group, err = realtime.NewRenewingOwnedGroup(route, provider.Observe, ownedRenewedGroupLease)
	}
	if err != nil {
		t.Fatal(err)
	}
	owned := realtime.ProtectedWorldConfig{
		Admit: func() (context.Context, func(), bool) { return ctx, func() {}, ctx.Err() == nil },
		Bind:  sessions.Bind, LocalRegistry: registry, OwnedGroup: group, LocalBroker: broker,
		Audience: audience, Authorize: authorize,
	}
	if audience != nil {
		owned.AuthorizeOwnedGroupSend = provider.AuthorizeSend
		missing := owned
		missing.LocalBroker = nil
		if unexpected, err := realtime.New(realtime.Config{ProtectedWorld: &missing}); unexpected != nil || err == nil {
			t.Fatal("combined routes accepted an implicit broker")
		}
		foreign, err := channel.ParseWorldRoutingKey(channel.KindGuild, actor.Tenant.String(), "other-world", route.ID().String())
		if err != nil {
			t.Fatal(err)
		}
		mismatched := owned
		mismatched.OwnedGroup, err = realtime.NewOwnedGroup(foreign, provider.Observe, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if unexpected, err := realtime.New(realtime.Config{ProtectedWorld: &mismatched}); unexpected != nil || err == nil {
			t.Fatal("combined routes accepted a different authority scope")
		}
	}
	adapter, err := realtime.New(realtime.Config{ProtectedWorld: &owned})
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
	subscribeWorld := func() {
		t.Helper()
		if reply := command(&protocol.Command{Id: 4, Subscribe: &protocol.SubscribeRequest{Channel: controlTopic}}); reply.Error != nil || reply.Subscribe == nil {
			t.Fatal("existing connection could not subscribe to the exact World topic")
		}
	}
	if audience != nil {
		subscribeWorld()
	}
	worldEnvelope := func(raw, body string) message.Envelope {
		t.Helper()
		id, err := message.ParseID(raw)
		if err != nil {
			t.Fatal(err)
		}
		// Keep the test publication deterministic so the receiver can verify the exact envelope.
		// 保持测试发布可复现，便于接收方核对完整信封。
		item, err := message.NewEnvelope(id, body, time.Unix(1900000000, 0))
		if err != nil {
			t.Fatal(err)
		}
		return item
	}
	var baseline uint64
	return ownedGroupSocket{
		sendPlayer: func(target channel.RoutingKey, body string) (message.ID, error) {
			t.Helper()
			return adapter.SendOwnedGroup(ctx, token.Reveal(), target, body)
		},
		expectPlayer: func(id message.ID, body string) {
			t.Helper()
			reply := read()
			var got struct {
				Version int    `json:"protocol_version"`
				Type    string `json:"message_type"`
				Sender  string `json:"sender_id"`
				Tenant  string `json:"tenant_id"`
				World   string `json:"world_id"`
				Kind    string `json:"channel_kind"`
				Channel string `json:"channel_id"`
				ID      string `json:"message_id"`
				Body    string `json:"body"`
			}
			if reply.Push == nil || reply.Push.Channel != group.Topic() || reply.Push.Pub == nil || json.Unmarshal(reply.Push.Pub.Data, &got) != nil ||
				got.Version != 2 || got.Type != "player_chat" || got.Sender != actor.Account.String() ||
				got.Tenant != actor.Tenant.String() || got.World != actor.World.String() || got.Kind != "guild" ||
				got.Channel != route.ID().String() || got.ID != id.String() || got.Body != body {
				t.Fatal("original socket did not receive the exact group player envelope")
			}
		},
		publishWorld: func(id, body string) {
			t.Helper()
			if err := adapter.PublishProtectedAudienceAtRevision(ctx, control, 2, worldEnvelope(id, "wrong audience revision")); err == nil {
				t.Fatal("a pinned noncurrent audience reached the protected TLS broker")
			}
			if err := adapter.PublishProtectedAudienceAtRevision(ctx, control, 1, worldEnvelope(id, body)); err != nil {
				t.Fatal("could not publish World marker through protected TLS broker", err)
			}
		},
		expectWorld: func(id, body string) {
			t.Helper()
			want, err := publication.Encode(worldEnvelope(id, body))
			reply := read()
			if err != nil || reply.Push == nil || reply.Push.Channel != controlTopic || reply.Push.Pub == nil || !bytes.Equal(reply.Push.Pub.Data, want) {
				t.Fatal("original socket did not receive the exact World publication")
			}
		},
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
			if audience == nil {
				subscribeWorld()
			}
		},
	}
}
