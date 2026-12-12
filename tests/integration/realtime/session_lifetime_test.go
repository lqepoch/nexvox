package realtime_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/platform/standalone"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
)

func sessionCodecs() []parityEncoding {
	return []parityEncoding{
		{
			subprotocol: "centrifuge-json", messageType: websocket.TextMessage,
			encoder: protocol.NewJSONCommandEncoder().Encode,
			decoder: func(data []byte) parityReplyDecoder { return protocol.NewJSONReplyDecoder(data) },
		},
		{
			subprotocol: "centrifuge-protobuf", messageType: websocket.BinaryMessage,
			encoder: protocol.NewProtobufCommandEncoder().Encode,
			decoder: func(data []byte) parityReplyDecoder { return protocol.NewProtobufReplyDecoder(data) },
		},
	}
}

func TestExistingWebSocketExpiresEvenDuringSubscribe(t *testing.T) {
	for _, codec := range sessionCodecs() {
		t.Run(codec.subprotocol, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			expiry := time.Now().Truncate(time.Second).Add(3 * time.Second)
			policyEntered := make(chan struct{}, 1)
			tenant := "tenant-expiring"
			host, endpoint := startSessionHost(ctx, t, adapter.Config{
				Authenticate: func(_ context.Context, raw string) (adapter.Subject, error) {
					if raw != "short-lived" {
						return adapter.Subject{}, errors.New("unverified synthetic credential")
					}
					return adapter.Subject{TenantID: tenant, UserID: "local-user", ExpiresAt: expiry}, nil
				},
				AuthorizeSubscribe: func(ctx context.Context, _ adapter.Subject, key channel.WorldChannelKey) error {
					if key.Channel().String() == "slow" {
						select {
						case policyEntered <- struct{}{}:
						default:
						}
						// The policy would grant while identity was current. Delay across expiry.
						// 在身份有效时策略会允许；此处将返回延迟至身份过期。
						timer := time.NewTimer(time.Until(expiry.Add(25 * time.Millisecond)))
						defer timer.Stop()
						select {
						case <-ctx.Done():
							return ctx.Err()
						case <-timer.C:
						}
					}
					return nil
				},
			})
			general, generalTopic := sessionTopic(t, tenant, "general")
			_, slowTopic := sessionTopic(t, tenant, "slow")
			p := openParityPeer(ctx, t, endpoint, codec)
			expectSessionConnect(ctx, t, p, "short-lived", nil)
			expectSessionSubscribe(ctx, t, p, 2, generalTopic)
			// The subscribe acknowledgement precedes completion of upstream's setup
			// buffer, which can still discard offsetless publications. A later
			// command reply on this socket fences the synchronous subscription.
			// 订阅确认先于上游初始化缓冲结束，此时无偏移发布仍可能被丢弃。
			// 等待同一套接字上的后续命令响应，确保同步订阅完成。
			p.expectDenied(ctx, t, &protocol.Command{Id: 3, Publish: &protocol.PublishRequest{
				Channel: generalTopic, Data: []byte(`{"via":"client"}`),
			}})
			content := []byte(`{"checked":"before-expiry"}`)
			if err := host.Publish(ctx, general, content); err != nil {
				t.Fatal(err)
			}
			p.expectPublication(ctx, t, generalTopic, content)

			timer := time.NewTimer(time.Until(expiry.Add(-350 * time.Millisecond)))
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if !time.Now().Before(expiry) {
				t.Fatal("test did not reach a live socket before expiry")
			}
			sendSessionCommand(ctx, t, p, &protocol.Command{Id: 4, Subscribe: &protocol.SubscribeRequest{Channel: slowTopic}})
			select {
			case <-policyEntered:
			case <-ctx.Done():
				t.Fatal("slow subscribe did not reach policy while live")
			}
			waitExpiredWithoutGrant(ctx, t, p, 4)

			retry := openParityPeer(ctx, t, endpoint, codec)
			retry.expectDenied(ctx, t, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: "short-lived"}})
			retry.closeNormally(ctx, t)
		})
	}
}

func TestExistingWebSocketNewSubscribeRechecksRevocation(t *testing.T) {
	for _, codec := range sessionCodecs() {
		t.Run(codec.subprotocol, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			var revoked atomic.Bool
			host, endpoint := startSessionHost(ctx, t, adapter.Config{
				Authenticate: func(_ context.Context, raw string) (adapter.Subject, error) {
					switch raw {
					case "tenant-a-token":
						if !revoked.Load() {
							return adapter.Subject{TenantID: "tenant-a", UserID: "same-user", ExpiresAt: time.Now().Add(time.Minute)}, nil
						}
					case "tenant-b-token":
						return adapter.Subject{TenantID: "tenant-b", UserID: "same-user", ExpiresAt: time.Now().Add(time.Minute)}, nil
					}
					return adapter.Subject{}, errors.New("inactive synthetic credential")
				},
				AuthorizeSubscribe: func(_ context.Context, subject adapter.Subject, _ channel.WorldChannelKey) error {
					if subject.TenantID == "tenant-a" && revoked.Load() {
						return errors.New("synthetic session revoked")
					}
					return nil
				},
			})
			_, aTopic := sessionTopic(t, "tenant-a", "general")
			_, aNext := sessionTopic(t, "tenant-a", "second")
			bKey, bTopic := sessionTopic(t, "tenant-b", "general")

			p := openParityPeer(ctx, t, endpoint, codec)
			expectSessionConnect(ctx, t, p, "tenant-a-token", []byte(`{"tenant":"tenant-b"}`))
			expectSessionSubscribe(ctx, t, p, 2, aTopic)
			// A valid credential for a different tenant must start its own connection.
			// 另一租户即使持有有效凭证，也必须建立自己的连接。
			reply := p.exchange(ctx, t, &protocol.Command{Id: 3, Refresh: &protocol.RefreshRequest{Token: "tenant-b-token"}})
			if reply.Error == nil || reply.Error.Code != centrifuge.ErrorNotAvailable.Code || reply.Refresh != nil {
				t.Fatalf("an existing socket accepted a cross-tenant refresh: %v", reply)
			}
			p.expectDenied(ctx, t, &protocol.Command{Id: 4, Subscribe: &protocol.SubscribeRequest{Channel: bTopic}})

			revoked.Store(true)
			p.expectDenied(ctx, t, &protocol.Command{Id: 5, Subscribe: &protocol.SubscribeRequest{Channel: aNext}})
			p.expectDenied(ctx, t, &protocol.Command{Id: 6, Subscribe: &protocol.SubscribeRequest{Channel: bTopic}})
			p.closeNormally(ctx, t)

			retry := openParityPeer(ctx, t, endpoint, codec)
			retry.expectDenied(ctx, t, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: "tenant-a-token"}})
			retry.closeNormally(ctx, t)
			b := openParityPeer(ctx, t, endpoint, codec)
			expectSessionConnect(ctx, t, b, "tenant-b-token", nil)
			expectSessionSubscribe(ctx, t, b, 2, bTopic)
			// Fence subscription setup with a later reply on that same socket.
			// 通过同一连接上的后续响应确认订阅初始化完成。
			b.expectDenied(ctx, t, &protocol.Command{Id: 3, Publish: &protocol.PublishRequest{
				Channel: bTopic, Data: []byte(`{"via":"client"}`),
			}})
			data := []byte(`{"checked":"unrelated-tenant-still-live"}`)
			if err := host.Publish(ctx, bKey, data); err != nil {
				t.Fatal(err)
			}
			b.expectPublication(ctx, t, bTopic, data)
			b.closeNormally(ctx, t)
		})
	}
}

func startSessionHost(ctx context.Context, t *testing.T, cfg adapter.Config) (*standalone.Server, string) {
	t.Helper()
	owner, cancel := context.WithCancel(ctx)
	host, err := standalone.Start(owner, standalone.Config{ListenAddress: "127.0.0.1:0", DrainTimeout: 2 * time.Second}, cfg)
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
	return host, "ws://" + host.Addr().String() + standalone.WebSocketPath
}

func sessionTopic(t *testing.T, tenant, name string) (channel.WorldChannelKey, string) {
	t.Helper()
	tid, err := channel.ParseTenantID(tenant)
	if err != nil {
		t.Fatal(err)
	}
	world, _ := channel.ParseWorldID("fixture")
	room, err := channel.ParseChannelID(name)
	if err != nil {
		t.Fatal(err)
	}
	key, err := channel.NewWorldChannelKey(tid, world, room)
	if err != nil {
		t.Fatal(err)
	}
	topic, err := adapter.WorldTopic(key)
	if err != nil {
		t.Fatal(err)
	}
	return key, topic
}

func expectSessionConnect(ctx context.Context, t *testing.T, p *parityPeer, token string, data []byte) {
	t.Helper()
	reply := p.exchange(ctx, t, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: token, Data: data}})
	// The stock Expires and TTL response fields advertise client-side refresh, not server expiry.
	// 上游 Expires 和 TTL 响应字段用于声明客户端刷新，而非服务端到期。
	if reply.Connect == nil || reply.Error != nil || reply.Connect.Client == "" {
		t.Fatalf("expected an authenticated connection: %v", reply)
	}
}

func expectSessionSubscribe(ctx context.Context, t *testing.T, p *parityPeer, id uint32, topic string) {
	t.Helper()
	reply := p.exchange(ctx, t, &protocol.Command{Id: id, Subscribe: &protocol.SubscribeRequest{Channel: topic}})
	if reply.Subscribe == nil || reply.Error != nil {
		t.Fatalf("authorized subscribe was rejected: %v", reply)
	}
}

func sendSessionCommand(ctx context.Context, t *testing.T, p *parityPeer, cmd *protocol.Command) {
	t.Helper()
	deadline, _ := ctx.Deadline()
	if err := p.conn.SetWriteDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	frame, err := p.encoding.encoder(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.conn.WriteMessage(p.encoding.messageType, frame); err != nil {
		t.Fatal(err)
	}
}

func waitExpiredWithoutGrant(ctx context.Context, t *testing.T, p *parityPeer, id uint32) {
	t.Helper()
	for {
		reply, err := p.next(ctx)
		if websocket.IsCloseError(err, int(centrifuge.DisconnectExpired.Code)) {
			return
		}
		if err != nil {
			t.Fatalf("expected explicit connection-expired closure: %v", err)
		}
		if reply.Id != id || reply.Error == nil || reply.Error.Code != centrifuge.ErrorPermissionDenied.Code {
			t.Fatalf("late subscribe was admitted or had an unexpected reply: %v", reply)
		}
	}
}
