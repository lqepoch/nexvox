//go:build linux && amd64

package valkey_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestLocalValkeyTLSClusterPlannedHandoff verifies coordinated role exchange
// followed by NEW app/socket fanout. It makes no recovery or outage claim.
// TestLocalValkeyTLSClusterPlannedHandoff 验证协调角色切换及全新应用与套接字扇出，
// 不作恢复或服务中断保证。
func TestLocalValkeyTLSClusterPlannedHandoff(t *testing.T) {
	checkCoordinatedHandoff(t, false)
}

func TestLocalValkeyTLSClusterWithdrawBeforePlannedHandoff(t *testing.T) {
	checkCoordinatedHandoff(t, true)
}

func checkCoordinatedHandoff(t *testing.T, rehearseWithdrawal bool) {
	t.Helper()
	f := newClusterLocalFixture(t, true)
	const from, to = 0, clusterFixtureSize
	original, replica := f.nodes[from], f.nodes[to]
	if replica.min != -1 || replica.max != -1 || replica.replicaOf != "" || f.must(t, to, "DBSIZE") != "0" {
		t.Fatal("fixture replica must start empty and slotless")
	}
	if f.must(t, to, "CLUSTER", "REPLICATE", original.id) != "OK" {
		t.Fatal("owned replica configuration not accepted")
	}
	f.nodes[to].replicaOf = original.id
	f.waitExact(t)
	readyReplication(t, f, to, from)

	// Witness a real primary write through the replica's own TLS socket.
	// 通过副本自己的 TLS 套接字见证真实主节点写入。
	key := ""
	for i := range 64 {
		candidate := fmt.Sprintf("fixture-handoff-%d", i)
		slot, err := strconv.Atoi(f.must(t, from, "CLUSTER", "KEYSLOT", candidate))
		if err != nil {
			t.Fatal("invalid fixture slot query")
		}
		if slot >= original.min && slot <= original.max {
			key = candidate
			break
		}
	}
	const value = "synthetic-previous-primary-value"
	if key == "" || f.must(t, from, "SET", key, value) != "OK" {
		t.Fatal("could not seed exact old primary")
	}
	waitCluster(t, f.ctx, func() bool {
		actual, err := f.exchange(to, true, []string{"GET", key})
		return err == nil && actual == value
	})
	var before clusterFanoutWitness
	if rehearseWithdrawal {
		// A successful subtest includes both cancel/Wait cleanup fences. No role
		// command can run after a failed delivery or an unconfirmed old stop.
		// 子测试通过也要求两个旧宿主取消并确认退出；投递或停机未确认时不得请求切换。
		if !t.Run("old_application_fanout_and_confirmed_stop", func(t *testing.T) {
			before = checkClusterFanoutPhase(t, f, "before-")
		}) {
			t.Fatal("withhold handoff: old application phase not confirmed")
		}
		for _, endpoint := range before.endpoints {
			requireWithdrawnListener(t, f.ctx, endpoint)
		}
	}

	if f.must(t, to, "CLUSTER", "FAILOVER") != "OK" {
		t.Fatal("ordinary coordinated handoff initiation rejected")
	}

	// 'OK' means requested, not that roles have exchanged.
	// “OK” 仅表示已请求交接，不表示角色已切换。
	f.nodes[to].min, f.nodes[to].max, f.nodes[to].replicaOf = original.min, original.max, ""
	f.nodes[from].min, f.nodes[from].max, f.nodes[from].replicaOf = -1, -1, replica.id
	f.waitExact(t)
	readyReplication(t, f, from, to)
	if f.must(t, to, "GET", key) != value {
		t.Fatal("promoted fixture node did not retain the seeded key")
	}

	if !rehearseWithdrawal {
		t.Run("fresh_cross_node_application_fanout", func(t *testing.T) { checkClusterFanout(t, f) })
		return
	}
	t.Run("fresh_application_fanout_on_moved_and_control_routes", func(t *testing.T) {
		after := checkClusterFanoutPhase(t, f, "after-")
		if before.namespace == "" || before.namespace != after.namespace {
			t.Fatal("handoff comparison changed the broker namespace")
		}
		for owner := range clusterFixtureSize {
			newOwner := owner
			if owner == from {
				newOwner = to
			}
			if before.topics[owner] == "" || before.routes[owner] != after.routes[newOwner] ||
				before.topics[owner] != after.topics[newOwner] || before.wireNames[owner] != after.wireNames[newOwner] {
				t.Fatal("handoff comparison changed a moved or control wire route")
			}
		}
	})
}

// requireWithdrawnListener checks only the exact owned address, once, before handoff.
// requireWithdrawnListener 在交接前仅对已拥有的确切地址执行一次检查。
func requireWithdrawnListener(t *testing.T, parent context.Context, endpoint netip.AddrPort) {
	t.Helper()
	if endpoint.Addr() != netip.MustParseAddr("127.0.0.1") || endpoint.Port() == 0 {
		t.Fatal("cannot verify an unowned or missing application listener")
	}
	ctx, cancel := context.WithTimeout(parent, 300*time.Millisecond)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp4", endpoint.String())
	if conn != nil {
		_ = conn.Close()
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatal("withhold handoff: old listener not confirmed withdrawn")
	}
}

func readyReplication(t *testing.T, f *clusterLocalFixture, replica, primary int) {
	t.Helper()
	addr, port, err := net.SplitHostPort(f.nodes[primary].addr)
	if err != nil || addr != "127.0.0.1" {
		t.Fatal("unexpected fixture replication destination")
	}
	waitCluster(t, f.ctx, func() bool {
		fields := make(map[string]string)
		for _, line := range strings.Split(f.must(t, replica, "INFO", "REPLICATION"), "\r\n") {
			k, v, ok := strings.Cut(line, ":")
			if ok {
				fields[k] = v
			}
		}
		host, reportedPort := fields["master_host"], fields["master_port"]
		if host != "" && host != "127.0.0.1" {
			t.Fatal("replication advertised an unknown host")
		}
		if reportedPort != "" {
			endpoint := net.JoinHostPort(host, reportedPort)
			known := false
			for _, peer := range f.nodes {
				if endpoint == peer.addr {
					known = true
					break
				}
			}
			if !known {
				t.Fatal("replication advertised an unknown owned port")
			}
		}
		return fields["role"] == "slave" && host == addr && reportedPort == port &&
			fields["master_link_status"] == "up" && fields["master_sync_in_progress"] == "0"
	})
}
