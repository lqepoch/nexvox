//go:build linux && amd64

package valkey_test

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/platform/standalone"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

// This is the pinned Centrifuge partition formula. Valkey independently reports
// real ownership for the tags and actual subscription counts before fanout.
// 这是固定版本 Centrifuge 的分区算法；扇出前由 Valkey 独立确认真实槽归属及订阅计数。
func fixturePartition(topic string, count int) int {
	h := fnv.New64a()
	_, _ = h.Write([]byte(topic))
	key := h.Sum64()
	last, next := int64(-1), int64(0)
	for next < int64(count) {
		last = next
		key = key*2862933555777941757 + 1
		next = int64(float64(last+1) * (float64(int64(1)<<31) / float64((key>>33)+1)))
	}
	return int(last)
}

func checkClusterFanout(t *testing.T, f *clusterLocalFixture) {
	checkClusterFanoutPhase(t, f, "")
}

type clusterFanoutWitness struct {
	endpoints         [2]netip.AddrPort
	namespace         string
	routes            []channel.WorldChannelKey
	topics, wireNames []string
}

// checkClusterFanoutPhase returns wire identities; the enclosing subtest must
// also pass its registered shutdown checks before advancing a maintenance phase.
// checkClusterFanoutPhase 返回线路标识；进入下一维护阶段前，子测试还必须通过关闭检查。
func checkClusterFanoutPhase(t *testing.T, f *clusterLocalFixture, phase string) clusterFanoutWitness {
	const namespace = "tls-local"
	const partitions = 8
	endpoints := make([]string, 0, len(f.nodes))
	known := map[string]bool{}
	var unknownDestination atomic.Bool
	appCtx, stopApps := context.WithCancel(f.ctx)
	t.Cleanup(func() {
		stopApps()
		if unknownDestination.Load() {
			t.Error("cluster client observed a destination outside the owned topology")
		}
	})
	for _, n := range f.nodes {
		endpoints = append(endpoints, n.addr)
		known[n.addr] = true
	}
	cfg := adapter.Config{
		AttachBroker: adapter.WithValkey(valkey.Config{
			Mode: valkey.Cluster, Endpoints: endpoints, Namespace: namespace, TLS: f.tls, ShardedPartitions: partitions,
			ConnectTimeout: 500 * time.Millisecond, IOTimeout: 500 * time.Millisecond,
			AuthCredentials: func(c upstream.RedisAuthCredentialsContext) (upstream.RedisAuthCredentials, error) {
				if c.Address == nil || !known[c.Address.String()] {
					unknownDestination.Store(true)
					stopApps()
					return upstream.RedisAuthCredentials{}, errors.New("unknown fixture destination")
				}
				return upstream.RedisAuthCredentials{}, nil
			},
		}),
		Authenticate: func(_ context.Context, token string) (adapter.Subject, error) {
			switch token {
			case "tenant-a", "tenant-b":
				return adapter.Subject{TenantID: token, UserID: "fixture-user", ExpiresAt: time.Now().Add(time.Minute)}, nil
			default:
				return adapter.Subject{}, errors.New("unrecognized test identity")
			}
		},
		AuthorizeSubscribe: func(_ context.Context, s adapter.Subject, k channel.WorldChannelKey) error {
			if s.TenantID != k.Tenant().String() {
				return errors.New("foreign route")
			}
			return nil
		},
	}
	start := func() *standalone.Server {
		t.Helper()
		ctx, cancel := context.WithCancel(appCtx)
		host, err := standalone.Start(ctx, standalone.Config{ListenAddress: "127.0.0.1:0", DrainTimeout: 2 * time.Second}, cfg)
		if err != nil {
			cancel()
			t.Fatal("TLS cluster attachment did not start")
		}
		t.Cleanup(func() {
			cancel()
			done := make(chan error, 1)
			go func() { done <- host.Wait() }()
			deadline := time.NewTimer(3 * time.Second)
			defer deadline.Stop()
			select {
			case err := <-done:
				if err != nil {
					t.Error("owned host did not drain")
				}
			case <-deadline.C:
				t.Error("owned host cleanup not confirmed within deadline")
			}
		})
		return host
	}
	appA, appB := start(), start()
	if unknownDestination.Load() {
		t.Fatal("unexpected destination during scoped app attachment")
	}
	if appA.Addr() == appB.Addr() {
		t.Fatal("expected distinct application nodes")
	}
	peerA := connectClusterPeer(t, appCtx, appA, "tenant-b")
	peerB := connectClusterPeer(t, appCtx, appB, "tenant-a")

	routes := make([]channel.WorldChannelKey, len(f.nodes))
	topics := make([]string, len(f.nodes))
	wireNames := make([]string, len(f.nodes))
	partitionOwner := make([]int, partitions)
	for part := range partitions {
		slot, err := strconv.Atoi(f.must(t, 0, "CLUSTER", "KEYSLOT", fmt.Sprintf("%s.client.{%d}.fixture", namespace, part)))
		if err != nil || slot < 0 || slot >= clusterFixtureSlots {
			t.Fatal("unexpected Valkey result for partition tag")
		}
		partitionOwner[part] = -1
		for i, n := range f.nodes {
			if slot >= n.min && slot <= n.max {
				partitionOwner[part] = i
				break
			}
		}
		if partitionOwner[part] < 0 {
			t.Fatal("partition tag not mapped to exact slot owner")
		}
	}
	for candidate := range 64 {
		route := clusterTestRoute(t, "tenant-a", fmt.Sprintf("room-%02d", candidate))
		topic, err := adapter.WorldTopic(route)
		if err != nil {
			t.Fatal(err)
		}
		part := fixturePartition(topic, partitions)
		owner := partitionOwner[part]
		if topics[owner] == "" {
			routes[owner], topics[owner], wireNames[owner] = route, topic, fmt.Sprintf("%s.client.{%d}.%s", namespace, part, topic)
		}
	}
	firstOwner, primaryCount := -1, 0
	for i, topic := range topics {
		if f.nodes[i].min < 0 {
			continue
		}
		primaryCount++
		if firstOwner < 0 {
			firstOwner = i
		}
		if topic == "" {
			t.Fatal("bounded sample did not produce a route for every primary")
		}
		peerB.subscribe(t, topic, true)
		peerA.subscribe(t, topic, false)
	}
	if primaryCount != clusterFixtureSize {
		t.Fatal("unexpected primary count for application fanout")
	}
	for i, wire := range wireNames {
		if f.nodes[i].min < 0 {
			continue
		}
		waitCluster(t, appCtx, func() bool {
			actual := f.must(t, i, "PUBSUB", "SHARDNUMSUB", wire)
			name, n, ok := strings.Cut(actual, "\n")
			count, err := strconv.Atoi(n)
			if !ok || name != wire || err != nil || count < 0 {
				t.Fatal("wrong owned shard subscription observation")
			}
			return count > 0
		})
	}
	// The other tenant owns the same alias, and a successful reverse marker
	// bounds the preceding rejection without sleeping for an absent frame.
	// 另一租户使用相同别名；反向成功标记为此前拒绝提供有界观测，不等待不存在的帧。
	other := clusterTestRoute(t, "tenant-b", routes[firstOwner].Channel().String())
	otherTopic, err := adapter.WorldTopic(other)
	if err != nil {
		t.Fatal(err)
	}
	peerA.subscribe(t, otherTopic, true)
	peerB.subscribe(t, otherTopic, false)

	for i, route := range routes {
		if f.nodes[i].min < 0 {
			continue
		}
		body := fmt.Appendf(nil, `{"fixture_id":"%sprimary-%d"}`, phase, i)
		if err := appA.Publish(appCtx, route, body); err != nil {
			t.Fatal("local cluster publication failed")
		}
		peerB.expect(t, topics[i], body)
	}
	reverse := fmt.Appendf(nil, `{"fixture_id":"%sreverse-tenant-b"}`, phase)
	if err := appB.Publish(appCtx, other, reverse); err != nil {
		t.Fatal("local cluster reverse marker failed")
	}
	peerA.expect(t, otherTopic, reverse)
	final := fmt.Appendf(nil, `{"fixture_id":"%sfinal-tenant-a"}`, phase)
	if err := appA.Publish(appCtx, routes[firstOwner], final); err != nil {
		t.Fatal("local cluster forward marker failed")
	}
	peerB.expect(t, topics[firstOwner], final)
	for i := range f.nodes {
		ok, err := f.exactTopology(i, f.must(t, i, "CLUSTER", "NODES"))
		if err != nil || !ok {
			t.Fatal("cluster topology was not the same owned set after the application witness")
		}
	}
	return clusterFanoutWitness{endpoints: [2]netip.AddrPort{appA.Addr(), appB.Addr()}, namespace: namespace,
		routes: routes, topics: topics, wireNames: wireNames}
}

func clusterTestRoute(t *testing.T, tenant, room string) channel.WorldChannelKey {
	t.Helper()
	a, e1 := channel.ParseTenantID(tenant)
	w, e2 := channel.ParseWorldID("world")
	r, e3 := channel.ParseChannelID(room)
	k, e4 := channel.NewWorldChannelKey(a, w, r)
	if err := errors.Join(e1, e2, e3, e4); err != nil {
		t.Fatal("invalid fixed cluster test route")
	}
	return k
}

type clusterAppPeer struct {
	conn    *websocket.Conn
	decoder protocol.ReplyDecoder
	nextID  uint32
}

func connectClusterPeer(t *testing.T, ctx context.Context, host *standalone.Server, token string) *clusterAppPeer {
	t.Helper()
	endpoint := host.Addr()
	if endpoint.Addr().String() != "127.0.0.1" {
		t.Fatal("unowned app listener")
	}
	dial := websocket.Dialer{
		HandshakeTimeout: time.Second, Subprotocols: []string{"centrifuge-json"},
		NetDialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			if network != "tcp" || address != endpoint.String() {
				return nil, errors.New("unexpected fixture WS destination")
			}
			return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp4", address)
		},
	}
	conn, _, err := dial.DialContext(ctx, "ws://"+endpoint.String()+standalone.WebSocketPath, nil)
	if err != nil {
		t.Fatal("owned WS connection failed")
	}
	t.Cleanup(func() { _ = conn.Close() })
	conn.SetReadLimit(16 << 10)
	p := &clusterAppPeer{conn: conn}
	r := p.command(t, &protocol.Command{Connect: &protocol.ConnectRequest{Token: token}})
	if r.Error != nil || r.Connect == nil {
		t.Fatal("owned fixture identity failed")
	}
	return p
}

func (p *clusterAppPeer) command(t *testing.T, c *protocol.Command) *protocol.Reply {
	t.Helper()
	p.nextID++
	c.Id = p.nextID
	packet, err := protocol.NewJSONCommandEncoder().Encode(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.conn.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := p.conn.WriteMessage(websocket.TextMessage, packet); err != nil {
		t.Fatal(err)
	}
	r := p.next(t)
	if r.Id != c.Id {
		t.Fatal("unexpected WS command reply")
	}
	return r
}

func (p *clusterAppPeer) subscribe(t *testing.T, topic string, allowed bool) {
	t.Helper()
	r := p.command(t, &protocol.Command{Subscribe: &protocol.SubscribeRequest{Channel: topic}})
	if allowed && (r.Error != nil || r.Subscribe == nil) {
		t.Fatal("owned route subscription failed")
	}
	if !allowed && (r.Error == nil || r.Error.Code != upstream.ErrorPermissionDenied.Code) {
		t.Fatal("foreign route was not refused")
	}
}

func (p *clusterAppPeer) next(t *testing.T) *protocol.Reply {
	t.Helper()
	if err := p.conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for {
		if p.decoder != nil {
			r, err := p.decoder.Decode()
			if err == nil {
				return r
			}
			if !errors.Is(err, io.EOF) {
				t.Fatal("bad cluster WS reply")
			}
		}
		kind, bytes, err := p.conn.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			t.Fatal("owned cluster WS witness missing")
		}
		p.decoder = protocol.NewJSONReplyDecoder(bytes)
	}
}

func (p *clusterAppPeer) expect(t *testing.T, topic string, want []byte) {
	t.Helper()
	r := p.next(t)
	if r.Id != 0 || r.Error != nil || r.Push == nil || r.Push.Channel != topic || r.Push.Pub == nil || string(r.Push.Pub.Data) != string(want) {
		t.Fatal("owned WS received unexpected or foreign publication")
	}
}
