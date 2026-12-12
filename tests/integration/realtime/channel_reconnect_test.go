package realtime_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
)

// This is channel membership churn, not credential expiry or account revocation.
// 这里验证频道成员权限变化，不是凭证过期或账户撤销。
func TestAuthenticatedReconnectUsesCurrentChannelMembership(t *testing.T) {
	for _, codec := range sessionCodecs() {
		t.Run(codec.subprotocol, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			const tenant = "tenant-reconnect"
			const token = "local-reconnect-credential"
			removed, removedTopic := sessionTopic(t, tenant, "membership")
			kept, keptTopic := sessionTopic(t, tenant, "general")
			var removedAllowed atomic.Bool
			removedAllowed.Store(true)
			host, endpoint := startSessionHost(ctx, t, adapter.Config{
				Authenticate: func(_ context.Context, raw string) (adapter.Subject, error) {
					if raw != token {
						return adapter.Subject{}, errors.New("inactive local credential")
					}
					return adapter.Subject{TenantID: tenant, UserID: "local-account", ExpiresAt: time.Now().Add(time.Minute)}, nil
				},
				AuthorizeSubscribe: func(_ context.Context, subject adapter.Subject, key channel.WorldChannelKey) error {
					if subject.TenantID != tenant || !(key == kept || key == removed && removedAllowed.Load()) {
						return errors.New("channel membership inactive")
					}
					return nil
				},
			})
			publish := func(key channel.WorldChannelKey, body string) {
				t.Helper()
				if err := host.Publish(ctx, key, []byte(body)); err != nil {
					t.Fatal(err)
				}
			}
			connect := func() *parityPeer {
				t.Helper()
				p := openParityPeer(ctx, t, endpoint, codec)
				expectSessionConnect(ctx, t, p, token, nil)
				return p
			}
			subscribeLive := func(p *parityPeer, id uint32, topic string) {
				t.Helper()
				reply := p.exchange(ctx, t, &protocol.Command{Id: id, Subscribe: &protocol.SubscribeRequest{Channel: topic}})
				if reply.Error != nil || reply.Subscribe == nil || reply.Subscribe.Recoverable || reply.Subscribe.Recovered || len(reply.Subscribe.Publications) != 0 {
					t.Fatalf("expected live-only subscription: %v", reply)
				}
				// A later command reply fences the upstream subscription setup buffer.
				// 后续命令响应作为上游订阅初始化缓冲结束的边界。
				p.expectDenied(ctx, t, &protocol.Command{Id: id + 1, Publish: &protocol.PublishRequest{
					Channel: topic, Data: []byte(`{"via":"client"}`),
				}})

			}

			p := connect()
			subscribeLive(p, 2, removedTopic)
			subscribeLive(p, 4, keptTopic)
			publish(removed, `{"stage":"authorized-before-reconnect"}`)
			p.expectPublication(ctx, t, removedTopic, []byte(`{"stage":"authorized-before-reconnect"}`))
			p.closeNormally(ctx, t)

			removedAllowed.Store(false)
			publish(kept, `{"stage":"offline-no-replay"}`)
			p = connect()
			p.expectDenied(ctx, t, &protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: removedTopic}})
			subscribeLive(p, 3, keptTopic)
			// Interleave a denied-channel publication immediately before an entitled marker.
			// 在有权限的标记前发送没有权限的频道消息。
			publish(removed, `{"stage":"denied-after-reconnect"}`)
			publish(kept, `{"stage":"authorized-after-reconnect"}`)
			p.expectPublication(ctx, t, keptTopic, []byte(`{"stage":"authorized-after-reconnect"}`))
			p.closeNormally(ctx, t)

			removedAllowed.Store(true)
			p = connect()
			subscribeLive(p, 2, removedTopic)
			publish(removed, `{"stage":"authorized-after-restoration"}`)
			p.expectPublication(ctx, t, removedTopic, []byte(`{"stage":"authorized-after-restoration"}`))
			p.closeNormally(ctx, t)
		})
	}
}
