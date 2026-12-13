//go:build linux && amd64

package valkey_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/platform/standalone"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

func TestLocalValkeyTLSOrdinaryRetainedHandoff(t *testing.T) {
	f := newClusterLocalFixture(t, true)
	const from, to = 0, clusterFixtureSize
	original, replica := f.nodes[from], f.nodes[to]
	if f.must(t, to, "CLUSTER", "REPLICATE", original.id) != "OK" {
		t.Fatal("owned replica configuration not accepted")
	}
	f.nodes[to].replicaOf = original.id
	f.waitExact(t)
	readyReplication(t, f, to, from)

	const namespace = "ordinary-retained"
	known := make(map[string]bool, len(f.nodes))
	for _, member := range f.nodes {
		known[member.addr] = true
	}
	ctx, stop := context.WithCancel(f.ctx)
	defer stop()
	var outside atomic.Bool
	start := func(seeds ...string) *standalone.Server {
		t.Helper()
		op, cancel := context.WithCancel(ctx)
		host, err := standalone.Start(op, standalone.Config{ListenAddress: "127.0.0.1:0", DrainTimeout: 2 * time.Second}, adapter.Config{
			AttachBroker: adapter.WithValkey(valkey.Config{Mode: valkey.Cluster, Endpoints: seeds, Namespace: namespace,
				TLS: f.tls, ConnectTimeout: 500 * time.Millisecond, IOTimeout: 500 * time.Millisecond,
				AuthCredentials: func(c upstream.RedisAuthCredentialsContext) (upstream.RedisAuthCredentials, error) {
					if c.Address == nil || !known[c.Address.String()] {
						outside.Store(true)
						stop()
						return upstream.RedisAuthCredentials{}, errors.New("unexpected fixture destination")
					}
					return upstream.RedisAuthCredentials{}, nil
				}}),
			Authenticate: func(_ context.Context, token string) (adapter.Subject, error) {
				if token != "tenant-a" {
					return adapter.Subject{}, errors.New("unknown fixture token")
				}
				return adapter.Subject{TenantID: token, UserID: "ordinary-retained-user", ExpiresAt: time.Now().Add(time.Minute)}, nil
			},
			AuthorizeSubscribe: func(_ context.Context, s adapter.Subject, route channel.WorldChannelKey) error {
				if s.TenantID != route.Tenant().String() {
					return errors.New("foreign fixture route")
				}
				return nil
			},
		})
		if err != nil {
			cancel()
			t.Fatal("ordinary cluster attachment failed")
		}
		t.Cleanup(func() {
			cancel()
			if err := host.Wait(); err != nil {
				t.Error("ordinary fixture host did not drain")
			}
		})
		return host
	}
	publisher, subscriber := start(f.nodes[1].addr), start(original.addr)
	retained := connectClusterPeer(t, ctx, subscriber, "tenant-a")
	route := clusterTestRoute(t, "tenant-a", "ordinary-retained")
	topic, err := adapter.WorldTopic(route)
	if err != nil {
		t.Fatal(err)
	}
	retained.subscribe(t, topic, true)
	// The pinned ordinary cluster broker wraps the exact topic in hash-tag braces.
	// 固定版本的普通集群中间件为确切主题加上哈希标签花括号。
	wire := namespace + ".client.{" + topic + "}"
	ordinarySubscriptions := func(member int) int {
		t.Helper()
		response := f.must(t, member, "PUBSUB", "NUMSUB", wire)
		name, count, ok := strings.Cut(response, "\n")
		n, err := strconv.Atoi(count)
		if !ok || name != wire || err != nil || n < 0 {
			t.Fatal("incorrect Pub/Sub observation")
		}
		return n
	}
	marker := func(receiver *clusterAppPeer, channel channel.WorldChannelKey, name, body string) {
		t.Helper()
		if err := publisher.Publish(ctx, channel, []byte(body)); err != nil || outside.Load() {
			t.Fatal("owned ordinary app publication did not succeed")
		}
		receiver.expect(t, name, []byte(body))
	}
	marker(retained, route, topic, `{"marker":"before"}`)
	originalCount, total := 0, 0
	for i := range f.nodes {
		count := ordinarySubscriptions(i)
		total += count
		if i == from {
			originalCount = count
		}
	}
	if total == 0 {
		t.Fatal("Valkey did not witness an ordinary subscription before the handoff")
	}
	if f.must(t, to, "CLUSTER", "FAILOVER") != "OK" {
		t.Fatal("owned coordinated role change rejected")
	}
	f.nodes[to].min, f.nodes[to].max, f.nodes[to].replicaOf = original.min, original.max, ""
	f.nodes[from].min, f.nodes[from].max, f.nodes[from].replicaOf = -1, -1, replica.id
	f.waitExact(t)
	readyReplication(t, f, from, to)
	marker(retained, route, topic, `{"marker":"after-original-socket"}`)
	fresh := connectClusterPeer(t, ctx, subscriber, "tenant-a")
	freshRoute := clusterTestRoute(t, "tenant-a", "ordinary-new")
	freshTopic, err := adapter.WorldTopic(freshRoute)
	if err != nil {
		t.Fatal(err)
	}
	fresh.subscribe(t, topic, true)
	fresh.subscribe(t, freshTopic, true)
	marker(fresh, freshRoute, freshTopic, `{"marker":"after-new-channel"}`)
	shared := []byte(`{"marker":"after-retained-and-fresh"}`)
	if err := publisher.Publish(ctx, route, shared); err != nil || outside.Load() {
		t.Fatal("ordinary shared marker failed on the retained application")
	}
	retained.expect(t, topic, shared)
	fresh.expect(t, topic, shared)
	t.Logf("retained and new sockets delivered across a planned handoff; ordinary subscriptions before handoff: %d on original primary, %d across cluster", originalCount, total)
}
