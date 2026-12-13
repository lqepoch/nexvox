package centrifuge

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type ownedAudienceAccount func(context.Context, string) (identity.Authenticated, error)

func (a ownedAudienceAccount) Authenticate(ctx context.Context, raw string) (identity.Authenticated, error) {
	return a(ctx, raw)
}

type ownedAudienceIdentity struct {
	binding identity.SessionBinding
	digest  identity.SessionDigest
	issued  identity.IssuedSession
}

func (s *ownedAudienceIdentity) CurrentBinding(_ context.Context, tenant channel.TenantID, account identity.UserID) (identity.SessionBinding, error) {
	if tenant != s.binding.Actor.Tenant || account != s.binding.Actor.Account {
		return identity.SessionBinding{}, identity.ErrNoBinding
	}
	return s.binding, nil
}

func (s *ownedAudienceIdentity) Issue(_ context.Context, digest identity.SessionDigest, issued identity.IssuedSession, binding identity.SessionBinding) error {
	if binding != s.binding || issued.Actor != binding.Actor {
		return identity.ErrUnauthenticated
	}
	s.digest, s.issued = digest, issued
	return nil
}

func (s *ownedAudienceIdentity) Read(_ context.Context, digest identity.SessionDigest) (identity.IssuedSession, identity.SessionBinding, error) {
	if digest != s.digest {
		return identity.IssuedSession{}, identity.SessionBinding{}, identity.ErrNoBinding
	}
	return s.issued, s.binding, nil
}

func TestProtectedAdapterFencesTheActualAudienceSubscriptionAndWrite(t *testing.T) {
	for _, wire := range []protocol.Type{protocol.TypeJSON, protocol.TypeProtobuf} {
		t.Run(string(wire), func(t *testing.T) { verifyAdapterAudience(t, wire) })
	}
}

func verifyAdapterAudience(t *testing.T, wire protocol.Type) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	tenant, _ := channel.ParseTenantID("adapter-audience")
	world, _ := channel.ParseWorldID("world")
	room, _ := channel.ParseChannelID("room")
	otherRoom, _ := channel.ParseChannelID("foreign-room")
	route, _ := channel.NewWorldChannelKey(tenant, world, room)
	other, _ := channel.NewWorldChannelKey(tenant, world, otherRoom)
	account, _ := identity.ParseUserID("filing-account")
	character, _ := message.ParseID("filing-character")
	issuer, _ := message.ParseID("fixture-issuer")
	audience, _ := message.ParseID("fixture-audience")
	actor := identity.ProtectedActor{Tenant: tenant, Account: account, Character: character, World: world, Generation: 1, Revision: 1}
	until := time.Now().Add(30 * time.Second)
	auth := ownedAudienceAccount(func(_ context.Context, token string) (identity.Authenticated, error) {
		if token != "owned-adapter-fixture" {
			return identity.Authenticated{}, identity.ErrUnauthenticated
		}
		return identity.Authenticated{Tenant: tenant, User: account, ExpiresAt: until}, nil
	})
	sessions, err := identity.NewProtectedSessions(auth, &ownedAudienceIdentity{binding: identity.SessionBinding{Actor: actor, Active: true, ValidUntil: until}}, identity.SessionConfig{
		Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: 30 * time.Second, Timeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	token, _, err := sessions.Exchange(ctx, "owned-adapter-fixture", character)
	if err != nil {
		t.Fatal(err)
	}
	target, _ := sessionregistry.NewPrincipal(tenant, account.String())
	generations := &ownedWriteGenerations{target: target}
	generations.latest.Store(1)
	registry, err := sessionregistry.New(generations, sessionregistry.Config{
		GlobalLimit: 4, PerUserLimit: 2, ConcurrentNotify: 1, Timeout: time.Second, RetryDelay: time.Second, FreshnessLease: 10 * time.Second, Now: time.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	var revision atomic.Uint64
	revision.Store(1)
	owned, err := worldruntime.StartAudience(ctx, route, func(context.Context, channel.WorldChannelKey) (worldruntime.AudienceObservation, error) {
		value := revision.Load()
		return worldruntime.AudienceObservation{Revision: value, Enabled: value != 2, Started: time.Now()}, nil
	}, worldruntime.AudienceConfig{Refresh: 100 * time.Millisecond, Timeout: 200 * time.Millisecond, Lease: 4 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	wait := func(want uint64) {
		t.Helper()
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for owned.Revision(route) != want {
			select {
			case <-ctx.Done():
				t.Fatal("owned audience did not refresh", ctx.Err())
			case <-tick.C:
			}
		}
	}
	wait(1)
	config := &ProtectedWorldConfig{
		Admit: func() (context.Context, func(), bool) { return ctx, func() {}, true },
		Bind:  sessions.Bind, Audience: owned,
		Authorize: func(_ context.Context, subject identity.ProtectedActor, key channel.WorldChannelKey) error {
			if subject != actor || key != route {
				return identity.ErrUnauthenticated
			}
			return nil
		},
	}
	if bad, err := New(Config{ProtectedWorld: config}); err == nil || bad != nil {
		t.Fatal("protected audience profile accepted no freshness registry")
	}
	config.LocalRegistry = registry
	a, err := New(Config{ProtectedWorld: config})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		shutdown, done := context.WithTimeout(context.Background(), 2*time.Second)
		defer done()
		if err := a.Shutdown(shutdown); err != nil {
			t.Error(err)
		}
	})
	server := httptest.NewTLSServer(a)
	t.Cleanup(server.Close)
	tlsConfig := server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	tlsConfig.MinVersion = tls.VersionTLS13
	dial := websocket.Dialer{HandshakeTimeout: time.Second, TLSClientConfig: tlsConfig, Subprotocols: []string{"centrifuge-" + string(wire)}}
	conn, _, err := dial.DialContext(ctx, "wss"+strings.TrimPrefix(server.URL, "https"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	socket := &ownedWriteSocket{conn: conn, wire: wire}
	socket.command(t, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: token.Reveal()}})
	before, _ := worldruntime.AudienceTopic(route, 1)
	after, _ := worldruntime.AudienceTopic(route, 3)
	foreign, _ := worldruntime.AudienceTopic(other, 1)
	legacy, _ := WorldTopic(route)
	deniedSubscription := func(id uint32, name string) {
		t.Helper()
		command := &protocol.Command{Id: id, Subscribe: &protocol.SubscribeRequest{Channel: name}}
		encoder, kind := protocol.CommandEncoder(protocol.NewJSONCommandEncoder()), websocket.TextMessage
		if wire == protocol.TypeProtobuf {
			encoder, kind = protocol.NewProtobufCommandEncoder(), websocket.BinaryMessage
		}
		frame, err := encoder.Encode(command)
		if err != nil || conn.WriteMessage(kind, frame) != nil {
			t.Fatal("could not send owned denied subscription")
		}
		reply := socket.reply(t)
		if reply.Id != id || reply.Error == nil || reply.Subscribe != nil {
			t.Fatal("protected adapter admitted a noncurrent or foreign topic")
		}
	}
	for i, name := range []string{after, foreign, legacy} {
		// Check that the actual websocket policy denies every noncurrent spelling.
		// 验证实际 WebSocket 策略拒绝所有非当前主题。
		deniedSubscription(uint32(i+2), name)
	}
	waitSubscribed := func(topic string, activeRevision uint64) {
		t.Helper()
		ready, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for a.node.Hub().NumSubscribers(topic) != 1 || registry.Stats().Occupancy != 1 || owned.Revision(route) != activeRevision {
			select {
			case <-tick.C:
			case <-ready.Done():
				t.Fatalf("owned native subscription did not become ready at revision %d", activeRevision)
			}
		}
	}
	socket.command(t, &protocol.Command{Id: 5, Subscribe: &protocol.SubscribeRequest{Channel: before}})
	// The subscribe reply can reach the socket before the synchronous handler
	// releases its publication buffer. A second command on the same reader
	// witnesses that handler's completion without sending a second publication.
	// 订阅响应可能先于同步处理器释放发布缓冲区抵达连接。
	// 同一读取器的后续命令证明处理器已结束，无需重复发布。
	deniedSubscription(8, foreign)
	waitSubscribed(before, 1)
	send := func(name, body string) {
		t.Helper()
		// The in-process witness does not enable the protected product publisher.
		// 进程内见证不启用受保护的产品发布入口。
		if _, err := a.node.Publish(name, []byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Publish(ctx, route, []byte(`{"message":"must-stay-disabled"}`)); err == nil {
		t.Fatal("the audience switch enabled the product publisher")
	}
	t.Log("witnessing first authorized native publication")
	send(before, `{"message":"before-revoke"}`)
	socket.publication(t, before, `{"message":"before-revoke"}`)
	revision.Store(2)
	wait(0)
	send(before, `{"message":"must-be-fenced"}`)
	socket.command(t, &protocol.Command{Id: 6, Unsubscribe: &protocol.UnsubscribeRequest{Channel: before}})
	revision.Store(3)
	wait(3)
	socket.command(t, &protocol.Command{Id: 7, Subscribe: &protocol.SubscribeRequest{Channel: after}})
	deniedSubscription(9, foreign)
	waitSubscribed(after, 3)
	t.Log("witnessing the reopened native revision")
	send(after, `{"message":"after-reopen"}`)
	socket.publication(t, after, `{"message":"after-reopen"}`)
}
