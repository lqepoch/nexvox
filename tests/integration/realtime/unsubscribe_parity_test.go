package realtime_test

import (
	"context"
	"errors"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
)

func TestNativeUnsubscribeClosesOnlyTheSelectedSubscription(t *testing.T) {
	for _, codec := range sessionCodecs() {
		t.Run(codec.subprotocol, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			const tenant = "unsubscribe-tenant"
			removed, removedTopic := sessionTopic(t, tenant, "removed")
			retained, retainedTopic := sessionTopic(t, tenant, "retained")
			_, foreign := sessionTopic(t, "foreign-tenant", "retained")
			host, endpoint := startSessionHost(ctx, t, adapter.Config{
				Authenticate: func(_ context.Context, token string) (adapter.Subject, error) {
					if token != "owned-local-peer" {
						return adapter.Subject{}, errors.New("fixture credential refused")
					}
					return adapter.Subject{TenantID: tenant, UserID: "synthetic-member", ExpiresAt: time.Now().Add(time.Minute)}, nil
				},
				AuthorizeSubscribe: func(_ context.Context, actor adapter.Subject, want channel.WorldChannelKey) error {
					if actor.TenantID != tenant || actor.UserID != "synthetic-member" || !(want == retained || want == removed) {
						return errors.New("fixture scope refused")
					}
					return nil
				},
			})
			peer := openParityPeer(ctx, t, endpoint, codec)
			expectSessionConnect(ctx, t, peer, "owned-local-peer", nil)
			expectSessionSubscribe(ctx, t, peer, 2, removedTopic)
			expectSessionSubscribe(ctx, t, peer, 3, retainedTopic)
			// Fence both asynchronous writer transitions before publishing controlled frames.
			// 发布受控消息前，等待两次订阅在异步写入端完成初始化。
			peer.expectDenied(ctx, t, &protocol.Command{Id: 4, Subscribe: &protocol.SubscribeRequest{Channel: foreign}})
			send := func(key channel.WorldChannelKey, body string) {
				t.Helper()
				if err := host.Publish(ctx, key, []byte(body)); err != nil {
					t.Fatal(err)
				}
			}
			send(removed, `{"event":"before-removal"}`)
			peer.expectPublication(ctx, t, removedTopic, []byte(`{"event":"before-removal"}`))
			send(retained, `{"event":"before-retained"}`)
			peer.expectPublication(ctx, t, retainedTopic, []byte(`{"event":"before-retained"}`))

			unsubscribe := func(id uint32) {
				t.Helper()
				reply := peer.exchange(ctx, t, &protocol.Command{Id: id, Unsubscribe: &protocol.UnsubscribeRequest{Channel: removedTopic}})
				if reply.Error != nil || reply.Unsubscribe == nil {
					t.Fatalf("expected successful native unsubscribe: %v", reply)
				}
			}
			unsubscribe(5)
			// Targeted data emitted only after the unsubscribe reply must not precede
			// the next retained marker. No guarantee is made about pre-ACK queued frames.
			// 取消订阅响应后发送的目标消息不得出现在保留频道标记前；不推断响应前已排队的消息。
			send(removed, `{"event":"after-removal"}`)
			send(retained, `{"event":"retained-after-unsubscribe"}`)
			peer.expectPublication(ctx, t, retainedTopic, []byte(`{"event":"retained-after-unsubscribe"}`))

			unsubscribe(6)
			send(removed, `{"event":"after-repeated-removal"}`)
			send(retained, `{"event":"retained-after-repeat"}`)
			peer.expectPublication(ctx, t, retainedTopic, []byte(`{"event":"retained-after-repeat"}`))

			// A missing required channel is a typed WebSocket protocol close, not a
			// successful no-op or an ordinary command error.
			// 缺少必填频道时应返回明确的 WebSocket 协议关闭码，而不是成功或普通命令错误。
			sendSessionCommand(ctx, t, peer, &protocol.Command{Id: 7, Unsubscribe: &protocol.UnsubscribeRequest{}})
			reply, err := peer.next(ctx)
			if reply != nil || !websocket.IsCloseError(err, int(upstream.DisconnectBadRequest.Code)) {
				t.Fatalf("expected bad-request close on missing unsubscribe channel: %v, %v", reply, err)
			}
		})
	}
}
