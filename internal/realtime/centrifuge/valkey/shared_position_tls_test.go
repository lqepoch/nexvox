//go:build linux && amd64

package valkey_test

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/lqepoch/nexvox/internal/app/worldruntime"
)

func TestOwnedTLSValkeySharedPositionNativeComparison(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	_, conf, address := startOwnedStandaloneTLSValkey(t, ctx)
	conf.MinVersion = tls.VersionTLS13
	route := clusterTestRoute(t, "tenant-position", "position-control")
	shared, e1 := worldruntime.AudienceTopic(route, 2)
	baseline, e2 := worldruntime.AudienceTopic(route, 1)
	if e1 != nil || e2 != nil {
		t.Fatal("could not create disjoint protected audience topics", e1, e2)
	}
	const peers = 4
	meters := prometheus.NewRegistry()
	node, err := centrifuge.New(centrifuge.Config{
		ClientChannelPositionCheckDelay: 2 * time.Second, ClientPresenceUpdateInterval: 120 * time.Millisecond,
		Metrics: centrifuge.MetricsConfig{RegistererGatherer: meters, GetChannelNamespaceLabel: func(ch string) string {
			if ch == shared || ch == baseline {
				return ch
			}
			return "other"
		}},
		GetChannelMediumOptions: func(ch string) centrifuge.ChannelMediumOptions {
			return centrifuge.ChannelMediumOptions{SharedPositionSync: ch == shared}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	shard, err := centrifuge.NewRedisShard(node, centrifuge.RedisShardConfig{Address: address, TLSConfig: conf,
		ConnectTimeout: time.Second, IOTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(shard.Close)
	redisConfig := centrifuge.RedisBrokerConfig{Prefix: "owned-shared-position", Shards: []*centrifuge.RedisShard{shard}}
	broker, err := centrifuge.NewRedisBroker(node, redisConfig)
	if err != nil {
		t.Fatal(err)
	}
	node.SetBroker(broker)
	t.Cleanup(func() {
		end, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		if err := node.Shutdown(end); err != nil {
			t.Error(err)
		}
	})
	node.OnConnecting(func(_ context.Context, e centrifuge.ConnectEvent) (centrifuge.ConnectReply, error) {
		if e.Token != "owned-position-fixture" {
			return centrifuge.ConnectReply{}, centrifuge.ErrorPermissionDenied
		}
		return centrifuge.ConnectReply{Credentials: &centrifuge.Credentials{UserID: "owned-peer"}}, nil
	})
	node.OnConnect(func(c *centrifuge.Client) {
		c.OnSubscribe(func(e centrifuge.SubscribeEvent, cb centrifuge.SubscribeCallback) {
			if e.Channel != shared && e.Channel != baseline {
				cb(centrifuge.SubscribeReply{}, centrifuge.ErrorPermissionDenied)
				return
			}
			cb(centrifuge.SubscribeReply{Options: centrifuge.SubscribeOptions{EnablePositioning: true, EnableRecovery: true}}, nil)
		})
	})
	if err := node.Run(); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewTLSServer(centrifuge.NewWebsocketHandler(node, centrifuge.WebsocketConfig{}))
	t.Cleanup(server.Close)
	trust := server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	dial := websocket.Dialer{TLSClientConfig: trust, HandshakeTimeout: time.Second}
	wireURL := "wss" + strings.TrimPrefix(server.URL, "https")
	read := func(conn *websocket.Conn, bound time.Duration) *protocol.Reply {
		t.Helper()
		_ = conn.SetReadDeadline(time.Now().Add(bound))
		_, data, err := conn.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		reply, err := protocol.NewJSONReplyDecoder(data).Decode()
		if err != nil || reply == nil {
			t.Fatalf("invalid native wire reply: %v", err)
		}
		return reply
	}
	command := func(conn *websocket.Conn, id int, operation map[string]any) *protocol.Reply {
		t.Helper()
		operation["id"] = id
		if err := conn.WriteJSON(operation); err != nil {
			t.Fatal(err)
		}
		reply := read(conn, 2*time.Second)
		if reply.Id != uint32(id) || reply.Error != nil {
			t.Fatalf("native fixture command %d did not succeed", id)
		}
		return reply
	}
	front := map[string][]*websocket.Conn{}
	history := centrifuge.WithHistory(8, time.Minute)
	for _, ch := range []string{shared, baseline} {
		if _, err := node.Publish(ch, []byte(`{"marker":"before"}`), history); err != nil {
			t.Fatal(err)
		}
		for range peers {
			conn, _, err := dial.DialContext(ctx, wireURL, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			command(conn, 1, map[string]any{"connect": map[string]string{"token": "owned-position-fixture"}})
			state := command(conn, 2, map[string]any{"subscribe": map[string]string{"channel": ch}}).Subscribe
			if state == nil || !state.Positioned || !state.Recoverable || state.Epoch == "" || state.Offset != 1 {
				t.Fatal("actual native subscription did not enter the same positioned baseline")
			}
			front[ch] = append(front[ch], conn)
		}
	}
	count := func(ch string) int {
		t.Helper()
		sets, err := meters.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, set := range sets {
			if set.GetName() != "centrifuge_node_action_count" {
				continue
			}
			for _, metric := range set.GetMetric() {
				matchAction, matchTopic := false, false
				for _, label := range metric.GetLabel() {
					matchAction = matchAction || label.GetName() == "action" && label.GetValue() == "history_stream_top"
					matchTopic = matchTopic || label.GetName() == "channel_namespace" && label.GetValue() == ch
				}
				if matchAction && matchTopic {
					return int(metric.GetCounter().GetValue())
				}
			}
		}
		return 0
	}
	sharedStart, baselineStart := count(shared), count(baseline)
	waitCluster(t, ctx, func() bool { return count(baseline)-baselineStart >= peers && count(shared)-sharedStart > 0 })
	sharedCalls, baselineCalls := count(shared)-sharedStart, count(baseline)-baselineStart
	if sharedCalls >= baselineCalls {
		t.Fatalf("native position probes not reduced: shared=%d baseline=%d", sharedCalls, baselineCalls)
	}

	// Write one owned history record without pub/sub, using the public broker option.
	// 使用公开的中间件选项写入一条自有历史记录，但不发送 Pub/Sub。
	redisConfig.SkipPubSub = true
	writer, err := centrifuge.NewRedisBroker(node, redisConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	result, err := writer.Publish(shared, []byte(`{"marker":"owned-missing-frame"}`), centrifuge.PublishOptions{
		HistorySize: 8, HistoryTTL: time.Minute,
	})
	if err != nil || result.StreamPosition.Offset != 2 {
		t.Fatal("owned TLS history did not advance independently of Pub/Sub", err)
	}
	for _, conn := range front[shared] {
		notice := read(conn, 6*time.Second)
		if notice.Push == nil || notice.Push.Channel != shared || notice.Push.Pub != nil || notice.Push.Unsubscribe == nil ||
			notice.Push.Unsubscribe.Code != centrifuge.UnsubscribeCodeInsufficient {
			t.Fatal("shared topic did not report native insufficient state without emitting the missing body")
		}
	}
	for _, conn := range front[shared] {
		command(conn, 3, map[string]any{"subscribe": map[string]string{"channel": shared}})
	}
	if _, err := node.Publish(baseline, []byte(`{"marker":"unaffected"}`), history); err != nil {
		t.Fatal(err)
	}
	for _, conn := range front[baseline] {
		msg := read(conn, 2*time.Second)
		if msg.Push == nil || msg.Push.Channel != baseline || msg.Push.Pub == nil ||
			string(msg.Push.Pub.Data) != `{"marker":"unaffected"}` {
			t.Fatal("the independent baseline topic was affected by a shared-position miss")
		}
	}
	if _, err := node.Publish(shared, []byte(`{"marker":"resubscribed"}`), history); err != nil {
		t.Fatal(err)
	}
	for _, conn := range front[shared] {
		msg := read(conn, 2*time.Second)
		if msg.Push == nil || msg.Push.Channel != shared || msg.Push.Pub == nil ||
			string(msg.Push.Pub.Data) != `{"marker":"resubscribed"}` {
			t.Fatal("the original socket did not receive the exact frame after resubscribe")
		}
	}
	t.Logf("Owned TLS Valkey native position probe attempts: shared=%d, baseline=%d for %d peers per topic", sharedCalls, baselineCalls, peers)
}
