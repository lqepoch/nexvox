package centrifuge

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"
)

// The following isolated native fixture observes the provider ABI. It does
// not use encoded payloads as an authorization rule in the protected adapter.
// 以下隔离的原生测试验证提供方接口，不将编码负载用作受保护适配器的授权规则。
func TestOwnedNativeRecoveryExposesScopedCommandAndReply(t *testing.T) {
	for _, wire := range []protocol.Type{protocol.TypeJSON, protocol.TypeProtobuf} {
		t.Run(string(wire), func(t *testing.T) {
			const topic = "owned-recovery-scope"
			const body = `{"fixture":"after reconnect"}`
			node, err := upstream.New(upstream.Config{
				RecoveryMaxPublicationLimit: 4,
				Metrics:                     upstream.MetricsConfig{RegistererGatherer: prometheus.NewRegistry(), GetChannelNamespaceLabel: func(string) string { return "owned" }},
			})
			if err != nil {
				t.Fatal(err)
			}
			node.OnConnecting(func(ctx context.Context, e upstream.ConnectEvent) (upstream.ConnectReply, error) {
				if e.Token != "owned-resume-client" {
					return upstream.ConnectReply{}, upstream.ErrorPermissionDenied
				}
				return upstream.ConnectReply{Context: ctx, Credentials: &upstream.Credentials{UserID: "owned-client"}}, nil
			})
			node.OnConnect(func(c *upstream.Client) {
				c.OnSubscribe(func(e upstream.SubscribeEvent, cb upstream.SubscribeCallback) {
					if e.Channel != topic {
						cb(upstream.SubscribeReply{}, upstream.ErrorPermissionDenied)
						return
					}
					cb(upstream.SubscribeReply{Options: upstream.SubscribeOptions{EnablePositioning: true, EnableRecovery: true}}, nil)
				})
			})
			var gate atomic.Pointer[upstream.StreamPosition]
			var commandObserved, replyObserved atomic.Int32
			node.OnCommandRead(func(_ *upstream.Client, e upstream.CommandReadEvent) error {
				req := e.Command.Subscribe
				if req == nil || !req.Recover {
					return nil
				}
				want := gate.Load()
				if want == nil || req.Channel != topic || req.Epoch != want.Epoch || req.Offset != want.Offset {
					return upstream.ErrorPermissionDenied
				}
				commandObserved.Add(1)
				return nil
			})
			node.OnTransportWrite(func(_ *upstream.Client, e upstream.TransportWriteEvent) bool {
				if e.FrameType != protocol.FrameTypeSubscribe {
					return true
				}
				var reply *protocol.Reply
				var err error
				if wire == protocol.TypeProtobuf {
					reply = new(protocol.Reply)
					err = reply.UnmarshalCF(e.Data)
				} else {
					reply, err = protocol.NewJSONReplyDecoder(e.Data).Decode()
				}
				if err != nil || reply.Subscribe == nil || len(reply.Subscribe.Publications) == 0 {
					return true
				}
				if e.Channel != topic || !reply.Subscribe.Recovered {
					return false
				}
				replyObserved.Add(1)
				return true
			})
			if err := node.Run(); err != nil {
				t.Fatal(err)
			}
			server := httptest.NewTLSServer(upstream.NewWebsocketHandler(node, upstream.WebsocketConfig{}))
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				_ = node.Shutdown(ctx)
				server.Close()
			})
			open := func() *ownedWriteSocket {
				t.Helper()
				d := websocket.Dialer{TLSClientConfig: server.Client().Transport.(*http.Transport).TLSClientConfig.Clone(),
					Subprotocols: []string{"centrifuge-" + string(wire)}, HandshakeTimeout: time.Second}
				socket, _, err := d.DialContext(t.Context(), "wss"+strings.TrimPrefix(server.URL, "https"), nil)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = socket.Close() })
				p := &ownedWriteSocket{conn: socket, wire: wire}
				p.command(t, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: "owned-resume-client"}})
				return p
			}
			first := open()
			res := first.exchange(t, &protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topic, Positioned: true, Recoverable: true}})
			if res.Error != nil || res.Subscribe == nil || res.Subscribe.Epoch == "" {
				t.Fatal("initial native subscription did not produce a stream position")
			}
			pos := &upstream.StreamPosition{Epoch: res.Subscribe.Epoch, Offset: res.Subscribe.Offset}
			gate.Store(pos)
			_ = first.conn.Close()
			if _, err := node.Publish(topic, []byte(body), upstream.WithHistory(4, 10*time.Second)); err != nil {
				t.Fatal(err)
			}
			second := open()
			res = second.exchange(t, &protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{
				Channel: topic, Recover: true, Recoverable: true, Positioned: true, Epoch: pos.Epoch, Offset: pos.Offset,
			}})
			if res.Error != nil || res.Subscribe == nil || !res.Subscribe.Recovered ||
				len(res.Subscribe.Publications) != 1 || string(res.Subscribe.Publications[0].Data) != body ||
				commandObserved.Load() != 1 || replyObserved.Load() != 1 {
				t.Fatalf("resume flags: %t, publish_count=%d, pre=%d, write=%d, reply_error=%v", res.GetSubscribe().GetRecovered(), len(res.GetSubscribe().GetPublications()), commandObserved.Load(), replyObserved.Load(), res.Error)
			}
		})
	}
}

func TestProtectedRecoveryGateDistinguishesCapabilityFromResume(t *testing.T) {
	for _, tc := range []struct {
		name string
		cmd  *protocol.Command
		deny bool
	}{
		{"normal", &protocol.Command{Subscribe: &protocol.SubscribeRequest{Channel: "owned"}}, false},
		{"capability-handled-by-route-policy", &protocol.Command{Subscribe: &protocol.SubscribeRequest{Recoverable: true}}, false},
		{"explicit-resume", &protocol.Command{Subscribe: &protocol.SubscribeRequest{Recover: true}}, true},
		{"cursor-epoch-only", &protocol.Command{Subscribe: &protocol.SubscribeRequest{Epoch: "fixture"}}, true},
		{"cursor-offset-only", &protocol.Command{Subscribe: &protocol.SubscribeRequest{Offset: 1}}, true},
		{"attach-embedded-server-resume", &protocol.Command{Connect: &protocol.ConnectRequest{Subs: map[string]*protocol.SubscribeRequest{"owned": {Recover: true}}}}, true},
		{"plain-connect", &protocol.Command{Connect: &protocol.ConnectRequest{}}, false},
		{"nil-command", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := rejectUnapprovedProtectedRecovery(tc.cmd)
			if (err != nil) != tc.deny || (tc.deny && err != upstream.ErrorPermissionDenied) {
				t.Fatalf("unexpected recovery classification: %v", err)
			}
		})
	}
}
