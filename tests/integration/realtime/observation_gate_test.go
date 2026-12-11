package realtime_test

import (
	"context"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
)

func TestNativeSubscriptionDoesNotEnableHistoryOrPresence(t *testing.T) {
	for _, codec := range sessionCodecs() {
		t.Run(codec.subprotocol, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			keys, topics, tenants := makeTopics(t)
			host, endpoint := startLocal(t, tenants)
			a := openParityPeer(ctx, t, endpoint, codec)
			b := openParityPeer(ctx, t, endpoint, codec)
			for i, peer := range []*parityPeer{a, b} {
				expectSessionConnect(ctx, t, peer, tenants[i], nil)
				expectSessionSubscribe(ctx, t, peer, 2, topics[i])
				peer.expectDenied(ctx, t, &protocol.Command{Id: 3, Subscribe: &protocol.SubscribeRequest{Channel: topics[1-i]}})
			}
			// Verify a real foreign subscription exists, not just a plausible topic.
			// 验证另一个租户确有实时订阅，而不是只构造格式合法的主题。
			foreign := []byte(`{"fixture":"foreign-live"}`)
			if err := host.Publish(ctx, keys[1], foreign); err != nil {
				t.Fatal(err)
			}
			b.expectPublication(ctx, t, topics[1], foreign)
			initial := []byte(`{"fixture":"own-live-before"}`)
			if err := host.Publish(ctx, keys[0], initial); err != nil {
				t.Fatal(err)
			}
			a.expectPublication(ctx, t, topics[0], initial)

			// The pinned adapter enables Subscribe, but does not mount the separate
			// native query handlers. Both own and foreign topics are unavailable.
			// 固定版本适配器已启用订阅，但未挂载独立查询处理器；自身及跨租户主题均不可查询。
			var id uint32 = 4
			for _, topic := range topics {
				for _, cmd := range []*protocol.Command{
					{History: &protocol.HistoryRequest{Channel: topic, Limit: 1}},
					{Presence: &protocol.PresenceRequest{Channel: topic}},
					{PresenceStats: &protocol.PresenceStatsRequest{Channel: topic}},
				} {
					cmd.Id = id
					id++
					r := a.exchange(ctx, t, cmd)
					if r.Error == nil || r.Error.Code != upstream.ErrorNotAvailable.Code ||
						r.Error.Message != upstream.ErrorNotAvailable.Message || r.History != nil ||
						r.Presence != nil || r.PresenceStats != nil || r.Push != nil {
						t.Fatalf("native observer command returned data or an unexpected status: %v", r)
					}
				}
			}
			after := []byte(`{"fixture":"own-live-after"}`)
			if err := host.Publish(ctx, keys[0], after); err != nil {
				t.Fatal(err)
			}
			a.expectPublication(ctx, t, topics[0], after)
			a.closeNormally(ctx, t)
			b.closeNormally(ctx, t)
		})
	}
}
