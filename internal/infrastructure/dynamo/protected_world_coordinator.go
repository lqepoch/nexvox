package dynamo

import (
	"context"
	"crypto/rand"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const (
	ownedWorldTopologyLimit = 8
	ownedWorldPollInterval  = 250 * time.Millisecond
	ownedWorldDiscoveryRest = time.Second
)

var errOwnedTopologyLimit = errors.New("owned World stream exceeds the topology limit")

// RunOwnedLeasedWorldTopology runs the existing lease-fenced reader on each
// eligible shard of one explicitly named owned stream. The initial anchor
// must be observed or have a durable completion; it is not a single-shard cap.
// RunOwnedLeasedWorldTopology 在确切指定的自有流中，为各合格分片运行已有租约读取器。
// 启动锚点必须可见或已持久化完成；它不是单分片上限。
func (a *ProtectedWorldAppender) RunOwnedLeasedWorldTopology(ctx context.Context, client protectedWorldStreamClient, control protectedShardLeaseClient, controlTable, source, anchor, ownerLabel string, route channel.WorldChannelKey, scope worldruntime.ProtectedDispatchScope) error {
	if a == nil || !a.requireRouteGrant || a.requireAudienceGrant || a.messages == nil || ctx == nil || client == nil || !validID(anchor) ||
		!validID(ownerLabel) || !route.Valid() || scope == nil {
		return ErrInvalid
	}
	owner := ownerLabel + "-" + rand.Text()
	if !validID(owner) {
		return ErrInvalid
	}
	leases, err := newProtectedShardLeases(control, controlTable, a.messages.table, source, 0)
	if err != nil {
		return err
	}
	discover := func(call context.Context) (protectedStreamTopology, error) {
		return leases.discoverProtectedStream(call, client)
	}
	initial, err := discover(ctx)
	if err != nil {
		return err
	}
	if _, found := initial[anchor]; !found {
		check, cancel := context.WithTimeout(ctx, requestBudget)
		defer cancel()
		done, err := leases.read(check, anchor)
		if err != nil || !done.closed {
			return ErrInvalidWorldWake
		}
	}
	return runOwnedTopology(ctx, initial, discover, ownedWorldDiscoveryRest,
		leases.parentComplete, func(life context.Context, shard string) error {
			lease, err := leases.acquire(life, shard, owner, ownedWorldShardLeaseTerm)
			if err != nil {
				return err
			}
			w := &ProtectedWorldShard{
				appender: a, client: client, streamARN: source, shardID: shard, owner: owner,
				after: lease.sequence, leased: &leasedWorldShard{scope: scope, ownedRoute: route, lease: lease},
			}
			_, err = w.Run(life, ownedWorldPollInterval)
			return err
		})
}

type ownedWorkerOutcome struct {
	shard string
	err   error
}

func runOwnedTopology(
	ctx context.Context, topology protectedStreamTopology,
	discover func(context.Context) (protectedStreamTopology, error), rest time.Duration,
	ready func(context.Context, protectedStreamTopology, string) (bool, error),
	run func(context.Context, string) error,
) error {
	life, stop := context.WithCancel(ctx)
	var group sync.WaitGroup
	defer func() {
		stop()
		group.Wait()
	}()
	active := make(map[string]bool)
	parked := make(map[string]bool)
	results := make(chan ownedWorkerOutcome, ownedWorldTopologyLimit)
	begin := func(t protectedStreamTopology) error {
		// Do not silently leave an oversized set partially staffed.
		// 不得默默地只为超出上限的拓扑安排部分读取者。
		if len(t) == 0 || len(t) > ownedWorldTopologyLimit {
			return errOwnedTopologyLimit
		}
		ids := make([]string, 0, len(t))
		for id := range t {
			if !active[id] && !parked[id] {
				ids = append(ids, id)
			}
		}
		for id := range parked {
			if _, visible := t[id]; !visible {
				delete(parked, id)
			}
		}
		sort.Strings(ids)
		for _, id := range ids {
			if life.Err() != nil || len(active) == ownedWorldTopologyLimit {
				break
			}
			ok, err := ready(life, t, id)
			if err != nil || !ok {
				continue
			}
			active[id] = true
			group.Go(func() {
				err := run(life, id)
				select {
				case results <- ownedWorkerOutcome{id, err}:
				case <-life.Done():
				}
			})
		}
		return nil
	}
	if err := begin(topology); err != nil {
		return err
	}
	tick := time.NewTicker(rest)
	defer tick.Stop()
	for {
		select {
		case <-life.Done():
			return life.Err()
		case result := <-results:
			delete(active, result.shard)
			switch {
			case errors.Is(result.err, ErrProtectedShardClosed), errors.Is(result.err, ErrProtectedShardHistoryTrimmed), errors.Is(result.err, ErrInvalidWorldWake):
				parked[result.shard] = true
			}
		case <-tick.C:
			t, err := discover(life)
			if err != nil {
				if errors.Is(err, ErrInvalidWorldWake) {
					return err
				}
				continue
			}
			if err := begin(t); err != nil {
				return err
			}
		}
	}
}
