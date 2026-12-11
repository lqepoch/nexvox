package realtime_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
)

func TestCredentialRotationRequiresFreshConnectAndSubscription(t *testing.T) {
	for _, codec := range sessionCodecs() {
		t.Run(codec.subprotocol, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			const tenant = "rotation-tenant"
			const oldToken = "local-original"
			const replacement = "local-replacement"
			key, topic := sessionTopic(t, tenant, "general")
			_, foreign := sessionTopic(t, "unrelated-tenant", "general")
			var rotated atomic.Bool
			var oldChecks, newChecks, subscriptions atomic.Int32
			host, endpoint := startSessionHost(ctx, t, adapter.Config{
				Authenticate: func(_ context.Context, raw string) (adapter.Subject, error) {
					switch raw {
					case oldToken:
						oldChecks.Add(1)
						if rotated.Load() {
							return adapter.Subject{}, errors.New("retired synthetic credential")
						}
					case replacement:
						newChecks.Add(1)
						if !rotated.Load() {
							return adapter.Subject{}, errors.New("replacement not issued")
						}
					default:
						return adapter.Subject{}, errors.New("unknown synthetic credential")
					}
					return adapter.Subject{TenantID: tenant, UserID: "local-member", ExpiresAt: time.Now().Add(time.Minute)}, nil
				},
				AuthorizeSubscribe: func(_ context.Context, who adapter.Subject, want channel.WorldChannelKey) error {
					subscriptions.Add(1)
					if want != key || who.TenantID != tenant || who.UserID != "local-member" {
						return errors.New("unexpected subscription scope")
					}
					return nil
				},
			})
			prior := openParityPeer(ctx, t, endpoint, codec)
			expectSessionConnect(ctx, t, prior, oldToken, nil)
			expectSessionSubscribe(ctx, t, prior, 2, topic)
			rotated.Store(true)

			// This transport intentionally has no in-band refresh handler, even for
			// a valid replacement of the same local account. Use a fresh connection.
			// 当前传输不支持带内刷新，即使新凭证属于同一本地账户；须重新建立连接。
			refresh := prior.exchange(ctx, t, &protocol.Command{Id: 3, Refresh: &protocol.RefreshRequest{Token: replacement}})
			if refresh.Error == nil || refresh.Error.Code != upstream.ErrorNotAvailable.Code || refresh.Refresh != nil || newChecks.Load() != 0 {
				t.Fatalf("same-account in-band refresh did not fail as unsupported: %+v", refresh)
			}
			prior.closeNormally(ctx, t)

			retired := openParityPeer(ctx, t, endpoint, codec)
			retired.expectDenied(ctx, t, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: oldToken}})
			retired.closeNormally(ctx, t)
			if subscriptions.Load() != 1 {
				t.Fatal("retired credentials reached subscription authority")
			}

			fresh := openParityPeer(ctx, t, endpoint, codec)
			freshConnect := fresh.exchange(ctx, t, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: replacement}})
			if freshConnect.Error != nil || freshConnect.Connect == nil || freshConnect.Connect.Client == "" ||
				len(freshConnect.Connect.Subs) != 0 || subscriptions.Load() != 1 {
				t.Fatalf("replacement did not connect without inheriting subscriptions: %+v", freshConnect)
			}
			expectSessionSubscribe(ctx, t, fresh, 2, topic)
			// The subsequent reply fences synchronous subscription setup before live publication.
			// 后续响应确认同步订阅初始化结束，然后才发布实时消息。
			fresh.expectDenied(ctx, t, &protocol.Command{Id: 3, Subscribe: &protocol.SubscribeRequest{Channel: foreign}})
			if subscriptions.Load() != 2 {
				t.Fatal("foreign subscription reached authority instead of being rejected at the tenant boundary")
			}
			data := []byte(`{"stage":"replacement-verified"}`)
			if err := host.Publish(ctx, key, data); err != nil {
				t.Fatal(err)
			}
			fresh.expectPublication(ctx, t, topic, data)
			fresh.closeNormally(ctx, t)
			if oldChecks.Load() != 2 || newChecks.Load() != 1 || subscriptions.Load() != 2 {
				t.Fatalf("unexpected authority calls: old=%d new=%d subscribe=%d", oldChecks.Load(), newChecks.Load(), subscriptions.Load())
			}
		})
	}
}
