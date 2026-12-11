package main

import (
	"context"
	"errors"
	"strconv"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const (
	newShardCount = 20
	churnSize     = 2500
	oldEpoch      = 1
	newEpoch      = 2
)

type routedPeer struct{ id, epoch int }
type churnTopology struct {
	buckets  []map[channel.WorldChannelKey][]routedPeer
	owners   []uint8
	regulars []channel.WorldChannelKey
	hot      channel.WorldChannelKey
}
type phaseReport struct {
	Epoch                 int   `json:"epoch"`
	Shards                int   `json:"shards"`
	UsersPerShard         []int `json:"users_per_shard"`
	HotDeliveriesPerShard []int `json:"hot_deliveries_per_shard"`
	Expected              int   `json:"expected_deliveries"`
	Observed              int   `json:"observed_deliveries"`
	HotDeliveries         int   `json:"hot_deliveries"`
	Missing               int   `json:"missing"`
	Duplicate             int   `json:"duplicate"`
	StaleEpoch            int   `json:"stale_epoch"`
	WrongShard            int   `json:"wrong_shard"`
	RemovedMember         int   `json:"removed_member"`
	WrongScope            int   `json:"wrong_scope"`
}

type churnReport struct {
	Scope                 string      `json:"scope"`
	LogicalUsers          int         `json:"logical_users"`
	NetworkConnections    int         `json:"actual_network_connections"`
	Channels              int         `json:"channels"`
	HotUsersPerPhase      int         `json:"hot_users_per_phase"`
	PublicationsPerPhase  int         `json:"logical_publications_per_phase"`
	UsersMoved            int         `json:"users_moved"`
	RetainedHotUsersMoved int         `json:"retained_hot_users_moved"`
	HotLeft               int         `json:"hot_left"`
	HotJoined             int         `json:"hot_joined"`
	Before                phaseReport `json:"before"`
	After                 phaseReport `json:"after"`
}

func simulateChurn(ctx context.Context) (churnReport, error) {
	r := churnReport{Scope: "two sequential immutable logical epochs; no sockets, pacing, network timing, live migration or capacity evidence",
		LogicalUsers: simulatedUsers, Channels: len(tenantSizes)*regularPerTenant + 1, HotUsersPerPhase: hotSubscribers,
		PublicationsPerPhase: len(tenantSizes)*regularPerTenant + hotPublications, HotLeft: churnSize, HotJoined: churnSize}
	static, err := constructRouting(ctx)
	if err != nil {
		return r, err
	}
	before, err := projectChurn(ctx, static, oldEpoch)
	if err != nil {
		return r, err
	}
	after, err := projectChurn(ctx, static, newEpoch)
	if err != nil {
		return r, err
	}
	r.Before, err = reconcileChurn(ctx, before, oldEpoch)
	if err != nil {
		return r, err
	}
	r.After, err = reconcileChurn(ctx, after, newEpoch)
	if err != nil {
		return r, err
	}
	for id, owner := range before.owners {
		if owner != after.owners[id] {
			r.UsersMoved++
			if id >= churnSize && id < hotSubscribers {
				r.RetainedHotUsersMoved++
			}
		}
	}
	if r.UsersMoved != 40000 || r.RetainedHotUsersMoved != 22012 {
		return r, errors.New("unexpected logical ownership transition")
	}
	return r, nil
}

func projectChurn(ctx context.Context, initial routing, epoch int) (churnTopology, error) {
	n := shards
	if epoch == newEpoch {
		n = newShardCount
	}
	result := churnTopology{buckets: make([]map[channel.WorldChannelKey][]routedPeer, n),
		owners: make([]uint8, simulatedUsers), regulars: initial.regulars, hot: initial.hot}
	for i := range result.buckets {
		result.buckets[i] = make(map[channel.WorldChannelKey][]routedPeer)
	}
	add := func(id int, route channel.WorldChannelKey) {
		owner := id % n
		result.buckets[owner][route] = append(result.buckets[owner][route], routedPeer{id, epoch})
	}
	// The old index is read-only. The new epoch allocates independent buckets.
	// 旧索引只读；新周期分配独立的路由桶。
	for _, bucket := range initial.buckets {
		if err := ctx.Err(); err != nil {
			return churnTopology{}, err
		}
		for route, members := range bucket {
			for _, id := range members {
				if id < 0 || id >= simulatedUsers {
					return churnTopology{}, errors.New("initial model member outside population")
				}
				if route == initial.hot {
					if epoch == newEpoch && id < churnSize {
						continue
					}
				} else {
					result.owners[id] = uint8(id % n)
				}
				add(id, route)
			}
		}
	}
	if epoch == newEpoch {
		for id := hotSubscribers; id < hotSubscribers+churnSize; id++ {
			add(id, initial.hot)
		}
	}
	return result, nil
}

func reconcileChurn(ctx context.Context, topology churnTopology, epoch int) (phaseReport, error) {
	n := shards
	hotFirst, hotLimit := 0, 30000
	if epoch == newEpoch {
		n = newShardCount
		hotFirst, hotLimit = 2500, 32500
	}
	r := phaseReport{Epoch: epoch, Shards: n, UsersPerShard: make([]int, n), HotDeliveriesPerShard: make([]int, n),
		Expected: simulatedUsers + hotSubscribers*hotPublications}
	if len(topology.buckets) != n || len(topology.owners) != simulatedUsers || len(topology.regulars) != 4*regularPerTenant {
		return r, errors.New("inconsistent logical routing topology")
	}
	for id, owner := range topology.owners {
		reference := id - (id/n)*n
		if int(owner) != reference {
			return r, errors.New("unexpected logical owner assignment")
		}
		r.UsersPerShard[reference]++
	}
	last := make([]int, simulatedUsers)
	sequence := 0
	reconcileEvent := func(key channel.WorldChannelKey, expected publicationScope) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		alias := "hot"
		if !expected.hot {
			alias = "room-" + strconv.Itoa(expected.room)
		}
		if key.Tenant().String() != "model-tenant-"+strconv.Itoa(expected.tenant) ||
			key.World().String() != "model" || key.Channel().String() != alias {
			return errors.New("model route did not match independent schedule")
		}
		sequence++
		for owner, bucket := range topology.buckets {
			count := 0
			for _, target := range bucket[key] {
				if target.epoch != epoch {
					r.StaleEpoch++
					continue
				}
				id := target.id
				if id < 0 || id >= simulatedUsers {
					r.WrongScope++
					continue
				}
				if id-(id/n)*n != owner {
					r.WrongShard++
					continue
				}
				if expected.hot {
					switch {
					case id >= 35000:
						r.WrongScope++
						continue
					case id < hotFirst || id >= hotLimit:
						r.RemovedMember++
						continue
					}
				} else if !eligible(id, id-(id/shards)*shards, expected) {
					r.WrongScope++
					continue
				}
				if last[id] == sequence {
					r.Duplicate++
					continue
				}
				last[id] = sequence
				r.Observed++
				count++
				if expected.hot {
					r.HotDeliveries++
					r.HotDeliveriesPerShard[owner]++
				}
			}
			if expected.hot && count > hotSubscribers/n {
				return errors.New("too many unique logical hot recipients for shard")
			}
		}
		return nil
	}
	for i, key := range topology.regulars {
		if err := reconcileEvent(key, publicationScope{tenant: i / regularPerTenant, room: i % regularPerTenant}); err != nil {
			return r, err
		}
	}
	for range hotPublications {
		if err := reconcileEvent(topology.hot, publicationScope{tenant: 0, hot: true}); err != nil {
			return r, err
		}
	}
	r.Missing = r.Expected - r.Observed
	if r.Missing != 0 || r.Duplicate != 0 || r.StaleEpoch != 0 || r.WrongShard != 0 || r.RemovedMember != 0 || r.WrongScope != 0 {
		return r, errors.New("logical churn reconciliation mismatch")
	}
	for shard, nDelivered := range r.HotDeliveriesPerShard {
		if nDelivered != (hotSubscribers/n)*hotPublications || r.UsersPerShard[shard] != simulatedUsers/n {
			return r, errors.New("modeled shard distribution did not match the exact schedule")
		}
	}
	return r, nil
}
