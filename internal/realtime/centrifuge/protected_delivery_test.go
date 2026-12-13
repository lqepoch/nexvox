package centrifuge

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"

	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/session"
)

type ownedWriteGenerations struct {
	target sessionregistry.Principal
	latest atomic.Uint64
}

func (a *ownedWriteGenerations) CurrentGeneration(_ context.Context, p sessionregistry.Principal) (session.Generation, error) {
	if p == a.target {
		return session.Generation(a.latest.Load()), nil
	}
	return 1, nil
}

func TestProtectedTransportWriteFiltersFencedNativeSocket(t *testing.T) {
	for _, wire := range []protocol.Type{protocol.TypeJSON, protocol.TypeProtobuf} {
		t.Run(string(wire), func(t *testing.T) {
			const topic = "world:owned:primary:lease"
			tenant, _ := channel.ParseTenantID("owned")
			target, _ := sessionregistry.NewPrincipal(tenant, "target")
			peer, _ := sessionregistry.NewPrincipal(tenant, "peer")
			authority := &ownedWriteGenerations{target: target}
			authority.latest.Store(1)
			registry, err := sessionregistry.New(authority, sessionregistry.Config{
				GlobalLimit: 2, PerUserLimit: 1, ConcurrentNotify: 1, Timeout: time.Second, RetryDelay: time.Second,
				FreshnessLease: 10 * time.Second, Now: time.Now,
			})
			if err != nil {
				t.Fatal(err)
			}
			node, err := upstream.New(upstream.Config{})
			if err != nil {
				t.Fatal(err)
			}
			var blocked atomic.Int32
			node.OnTransportWrite(func(c *upstream.Client, e upstream.TransportWriteEvent) bool {
				allowed := protectedTransportWrite(c, e)
				if !allowed && c.UserID() == target.User() && e.FrameType == protocol.FrameTypePushPublication {
					blocked.Add(1)
				}
				return allowed
			})
			node.OnConnecting(func(ctx context.Context, e upstream.ConnectEvent) (upstream.ConnectReply, error) {
				p := target
				if e.Token == "peer-fixture" {
					p = peer
				} else if e.Token != "target-fixture" {
					return upstream.ConnectReply{}, upstream.ErrorPermissionDenied
				}
				ctx = context.WithValue(ctx, subjectKey{}, connectionSubject{delivery: &protectedDelivery{}})
				return upstream.ConnectReply{Context: ctx, Credentials: &upstream.Credentials{UserID: p.User()}}, nil
			})
			node.OnConnect(func(c *upstream.Client) {
				p := target
				if c.UserID() == peer.User() {
					p = peer
				}
				lifetime, err := session.New(time.Now().Add(time.Minute), 1)
				if err != nil {
					c.Disconnect(upstream.DisconnectServerError)
					return
				}
				// Hold the fenced socket open to prove wire filtering, not disconnection.
				// 保持被栅栏阻止的连接打开，以证明传输过滤，而不是断开连接。
				reg, err := registry.Register(c.Context(), p, c.ID(), lifetime, func(context.Context) error { return nil })
				if err != nil {
					c.Disconnect(upstream.DisconnectServerError)
					return
				}
				c.Context().Value(subjectKey{}).(connectionSubject).delivery.registration.Store(reg)
				c.OnDisconnect(func(upstream.DisconnectEvent) { reg.Release() })
				c.OnSubscribe(func(e upstream.SubscribeEvent, cb upstream.SubscribeCallback) {
					if e.Channel != topic {
						cb(upstream.SubscribeReply{}, upstream.ErrorPermissionDenied)
						return
					}
					cb(upstream.SubscribeReply{}, nil)
				})
			})
			if err := node.Run(); err != nil {
				t.Fatal(err)
			}
			server := httptest.NewTLSServer(upstream.NewWebsocketHandler(node, upstream.WebsocketConfig{}))
			t.Cleanup(func() {
				ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
				defer stop()
				if err := node.Shutdown(ctx); err != nil {
					t.Error(err)
				}
				server.Close()
			})
			open := func(token string) *ownedWriteSocket {
				t.Helper()
				dialer := websocket.Dialer{
					HandshakeTimeout: time.Second, TLSClientConfig: server.Client().Transport.(*http.Transport).TLSClientConfig.Clone(),
					Subprotocols: []string{"centrifuge-" + string(wire)},
				}
				socket, _, err := dialer.DialContext(t.Context(), "wss"+strings.TrimPrefix(server.URL, "https"), nil)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = socket.Close() })
				c := &ownedWriteSocket{conn: socket, wire: wire}
				c.command(t, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: token}})
				c.command(t, &protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topic}})
				// A later command on this same reader witnesses release of the
				// subscription buffer before the fixture publishes once.
				// 同一读取器的后续命令证明订阅缓冲区已释放，随后夹具仅发布一次。
				denied := c.exchange(t, &protocol.Command{Id: 3, Subscribe: &protocol.SubscribeRequest{Channel: "non-member"}})
				if denied.Error == nil || denied.Subscribe != nil {
					t.Fatal("the native readiness witness unexpectedly subscribed")
				}
				return c
			}
			fenced, unaffected := open("target-fixture"), open("peer-fixture")
			publish := func(body string) {
				t.Helper()
				if _, err := node.Publish(topic, []byte(body)); err != nil {
					t.Fatal(err)
				}
			}
			publish(`{"event":"before"}`)
			fenced.publication(t, topic, `{"event":"before"}`)
			unaffected.publication(t, topic, `{"event":"before"}`)
			authority.latest.Store(2)
			if state, err := registry.Reconcile(t.Context(), target); err != nil || state.Notified != 1 || state.Pending != 1 {
				t.Fatal("the exact target incarnation was not fenced", err)
			}
			publish(`{"event":"after-1"}`)
			publish(`{"event":"after-2"}`)
			unaffected.publication(t, topic, `{"event":"after-1"}`)
			unaffected.publication(t, topic, `{"event":"after-2"}`)
			fenced.command(t, &protocol.Command{Id: 4, Unsubscribe: &protocol.UnsubscribeRequest{Channel: topic}})
			if blocked.Load() != 2 || registry.Stats().Occupancy != 2 {
				t.Fatal("expected both publications to be filtered at the writer while the socket stayed open")
			}
		})
	}
}

type ownedWriteSocket struct {
	conn    *websocket.Conn
	wire    protocol.Type
	decoder protocol.ReplyDecoder
}

func (s *ownedWriteSocket) command(t *testing.T, command *protocol.Command) {
	t.Helper()
	reply := s.exchange(t, command)
	if reply.Error != nil || reply.Push != nil {
		t.Fatal("expected a successful response without a stale publication")
	}
}

func (s *ownedWriteSocket) exchange(t *testing.T, command *protocol.Command) *protocol.Reply {
	t.Helper()
	if err := s.conn.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	kind, encoder := websocket.TextMessage, protocol.CommandEncoder(protocol.NewJSONCommandEncoder())
	if s.wire == protocol.TypeProtobuf {
		kind, encoder = websocket.BinaryMessage, protocol.NewProtobufCommandEncoder()
	}
	data, err := encoder.Encode(command)
	if err != nil || s.conn.WriteMessage(kind, data) != nil {
		t.Fatal("could not send the native command")
	}
	reply := s.reply(t)
	if reply.Id != command.Id || reply.Push != nil {
		t.Fatal("expected the exact command response without a stale publication")
	}
	return reply
}

func (s *ownedWriteSocket) publication(t *testing.T, topic, body string) {
	t.Helper()
	reply := s.reply(t)
	if reply.Push == nil || reply.Push.Channel != topic || reply.Push.Pub == nil || string(reply.Push.Pub.Data) != body {
		t.Fatal("expected the exact native publication")
	}
}

func (s *ownedWriteSocket) reply(t *testing.T) *protocol.Reply {
	t.Helper()
	if err := s.conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for {
		if s.decoder == nil {
			_, data, err := s.conn.ReadMessage()
			if err != nil {
				t.Fatal(err)
			}
			if s.wire == protocol.TypeProtobuf {
				s.decoder = protocol.NewProtobufReplyDecoder(data)
			} else {
				s.decoder = protocol.NewJSONReplyDecoder(data)
			}
		}
		reply, err := s.decoder.Decode()
		if err == io.EOF {
			s.decoder = nil
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if reply.Id != 0 || reply.Push != nil {
			return reply
		}
	}
}

func TestProtectedGroupProofSlotsAreExactBoundedAndReclaimed(t *testing.T) {
	d := &protectedDelivery{}
	holder := &ownedGroupProof{stamp: 1}
	second := &ownedGroupProof{stamp: 2}
	for i := range protectedMaxGroupSubscriptions {
		if !d.saveGroupProof(string(rune('a'+i)), holder) {
			t.Fatalf("could not fill bounded slot %d", i)
		}
	}
	if d.saveGroupProof("overflow", second) || d.groupProof("overflow") != nil {
		t.Fatal("group proof cap was bypassed")
	}
	if !d.saveGroupProof("b", second) || d.groupProof("b") != second || d.groupProof("a") != holder {
		t.Fatal("replacing one group's proof affected another group")
	}
	d.dropGroupProof("c")
	if d.groupProof("c") != nil || !d.saveGroupProof("new-group", second) || d.groupProof("b") != second {
		t.Fatal("unsubscribe did not reclaim the exact slot")
	}
}
