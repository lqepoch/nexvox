// Command realtime-simulation exercises logical shard/task fanout without opening sockets.
// realtime-simulation 不打开套接字，只演练逻辑分片与消息扇出。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const (
	simulatedUsers   = 50000
	shards           = 16
	regularPerTenant = 64
	hotSubscribers   = 30000
	hotPublications  = 30
	payloadBytes     = 256
)

var tenantSizes = [...]int{35000, 5000, 5000, 5000}

type routing struct {
	buckets    [shards]map[channel.WorldChannelKey][]int
	regulars   []channel.WorldChannelKey
	hot        channel.WorldChannelKey
	population [shards]int
}

type publicationScope struct {
	tenant, room int
	hot          bool
}
type sample struct {
	Scope                string      `json:"scope"`
	LogicalUsers         int         `json:"logical_users"`
	ActualSockets        int         `json:"actual_network_connections"`
	Tenants              int         `json:"tenants"`
	Shards               int         `json:"shards"`
	UsersPerShard        [shards]int `json:"users_per_shard"`
	Channels             int         `json:"channels"`
	HotSubscribers       int         `json:"hot_subscribers"`
	HotPublications      int         `json:"simulated_hot_publications"`
	RegularPublications  int         `json:"simulated_regular_publications"`
	Expected             int         `json:"expected_logical_deliveries"`
	Observed             int         `json:"observed_logical_deliveries"`
	HotObserved          int         `json:"observed_hot_deliveries"`
	Missing              int         `json:"missing_logical_deliveries"`
	Duplicates           int         `json:"duplicate_logical_deliveries"`
	WrongScope           int         `json:"wrong_scope_logical_deliveries"`
	ShardFanouts         int         `json:"logical_shard_fanouts"`
	PayloadBytes         int         `json:"modeled_bytes_per_publication"`
	LogicalDeliveryBytes int64       `json:"modeled_delivery_bytes"`
	WorkDurationNS       int64       `json:"simulation_work_duration_ns"`
}

func run(ctx context.Context) (sample, error) {
	start := time.Now()
	topology, err := constructRouting(ctx)
	if err != nil {
		return sample{}, err
	}
	result, err := reconcileRouting(ctx, topology)
	result.WorkDurationNS = time.Since(start).Nanoseconds()
	return result, err
}

// constructRouting populates the model fixture's routing
// index. Reconciliation must not trust or reuse its membership decisions.
// constructRouting 构造待核验的模拟路由索引；核对应独立推导成员资格。
func constructRouting(ctx context.Context) (routing, error) {
	var topology routing
	for i := range topology.buckets {
		topology.buckets[i] = make(map[channel.WorldChannelKey][]int)
	}
	world, _ := channel.ParseWorldID("model")
	user := 0
	for tenantIndex, n := range tenantSizes {
		tenant, _ := channel.ParseTenantID("model-tenant-" + strconv.Itoa(tenantIndex))
		if tenantIndex == 0 {
			id, _ := channel.ParseChannelID("hot")
			topology.hot, _ = channel.NewWorldChannelKey(tenant, world, id)
		}
		rooms := [regularPerTenant]channel.WorldChannelKey{}
		for room := range rooms {
			id, _ := channel.ParseChannelID("room-" + strconv.Itoa(room))
			rooms[room], _ = channel.NewWorldChannelKey(tenant, world, id)
		}
		topology.regulars = append(topology.regulars, rooms[:]...)
		for local := range n {
			if user%1024 == 0 {
				if err := ctx.Err(); err != nil {
					return routing{}, err
				}
			}
			shard := user % shards
			// Rotate each block of room assignments so ordinary channels are
			// distributed across shards instead of correlating both modulo bases.
			// 每组频道分配轮转一次，避免编号取模使普通频道集中在单个分片。
			regular := rooms[(local+local/len(rooms))%len(rooms)]
			topology.buckets[shard][regular] = append(topology.buckets[shard][regular], user)
			if tenantIndex == 0 && local < hotSubscribers {
				topology.buckets[shard][topology.hot] = append(topology.buckets[shard][topology.hot], user)
			}
			topology.population[shard]++
			user++
		}
	}
	if user != simulatedUsers {
		return routing{}, errors.New("unexpected logical population")
	}
	return topology, nil
}

func reconcileRouting(ctx context.Context, topology routing) (sample, error) {
	r := sample{Scope: "deterministic logical fanout only; no sockets, broker, pacing, transport, latency or capacity evidence",
		LogicalUsers: simulatedUsers, Tenants: len(tenantSizes), Shards: shards, Channels: len(tenantSizes)*regularPerTenant + 1,
		HotSubscribers: hotSubscribers, HotPublications: hotPublications, RegularPublications: len(tenantSizes) * regularPerTenant,
		Expected: simulatedUsers + hotSubscribers*hotPublications, PayloadBytes: payloadBytes, UsersPerShard: topology.population}
	if len(topology.regulars) != r.RegularPublications {
		return r, errors.New("missing logical publication scopes")
	}
	last := make([]int, simulatedUsers)
	event := 0
	fanout := func(target channel.WorldChannelKey, expected publicationScope) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		event++
		expectedAlias := "hot"
		if !expected.hot {
			expectedAlias = "room-" + strconv.Itoa(expected.room)
		}
		if target.Tenant().String() != "model-tenant-"+strconv.Itoa(expected.tenant) ||
			target.World().String() != "model" || target.Channel().String() != expectedAlias {
			return errors.New("logical publication target differs from the expected schedule")
		}
		for shard, own := range topology.buckets {
			audience := own[target]
			if len(audience) > 0 {
				r.ShardFanouts++
			}
			for _, id := range audience {
				if !eligible(id, shard, expected) {
					r.WrongScope++
					continue
				}
				if last[id] == event {
					r.Duplicates++
					continue
				}
				last[id] = event
				r.Observed++
				if expected.hot {
					r.HotObserved++
				}
			}
		}
		return nil
	}
	for i, scope := range topology.regulars {
		if err := fanout(scope, publicationScope{tenant: i / regularPerTenant, room: i % regularPerTenant}); err != nil {
			return r, err
		}
	}
	for range hotPublications {
		if err := fanout(topology.hot, publicationScope{tenant: 0, hot: true}); err != nil {
			return r, err
		}
	}
	r.Missing = r.Expected - r.Observed
	r.LogicalDeliveryBytes = int64(r.Observed) * payloadBytes
	if r.Missing != 0 || r.Duplicates != 0 || r.WrongScope != 0 || r.HotObserved != hotSubscribers*hotPublications {
		return r, errors.New("logical fanout reconciliation mismatch")
	}
	return r, nil
}

// eligible independently derives the tenant from global population ranges,
// then inverts documented room rotation instead of reading the routing index.
// eligible 从全局人口区间独立确定租户，再反推频道轮转规则，不读取路由索引。
func eligible(id, shard int, expected publicationScope) bool {
	if id < 0 || id >= simulatedUsers || id-(id/shards)*shards != shard {
		return false
	}
	var tenant, base int
	switch {
	case id < 35000:
		tenant, base = 0, 0
	case id < 40000:
		tenant, base = 1, 35000
	case id < 45000:
		tenant, base = 2, 40000
	default:
		tenant, base = 3, 45000
	}
	if tenant != expected.tenant {
		return false
	}
	if expected.hot {
		return tenant == 0 && id < 30000
	}
	local := id - base
	block := local / regularPerTenant
	slot := local - block*regularPerTenant
	wantSlot := expected.room - block%regularPerTenant
	if wantSlot < 0 {
		wantSlot += regularPerTenant
	}
	return slot == wantSlot
}

func main() {
	if len(os.Args) != 1 && !(len(os.Args) == 2 && os.Args[1] == "--churn") {
		fmt.Fprintln(os.Stderr, "simulation has fixed profiles; use --churn for the two-epoch model")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var report any
	var err error
	if len(os.Args) == 2 {
		report, err = simulateChurn(ctx)
	} else {
		report, err = run(ctx)
	}
	if encodeErr := json.NewEncoder(os.Stdout).Encode(report); encodeErr != nil {
		fmt.Fprintln(os.Stderr, encodeErr)
		os.Exit(1)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
