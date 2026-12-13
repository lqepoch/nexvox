package dynamo

import (
	"context"
	"errors"
	"time"

	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const (
	ownedWorldShardLeaseTerm  = 20 * time.Second
	ownedWorldShardRouteLimit = 32
)

type leasedWorldShard struct {
	lease      protectedShardLease
	publishers map[channel.WorldChannelKey]worldruntime.ProtectedPublication
	scope      worldruntime.ProtectedDispatchScope
	ownedRoute channel.WorldChannelKey
}

// Open the lease-enabled path only for the explicitly verified owned topology.
// 仅对显式核验的自有拓扑启用持有租约的读取入口。
// OpenOwnedLeasedWorldShard mounts one exact fixture route through its host's whole-operation gate.
// OpenOwnedLeasedWorldShard 通过宿主管理整个操作的准入门挂载一个确切的测试路由。
func (a *ProtectedWorldAppender) OpenOwnedLeasedWorldShard(ctx context.Context, client protectedWorldStreamClient, control protectedShardLeaseClient, controlTable, source, shard, owner string, route channel.WorldChannelKey, scope worldruntime.ProtectedDispatchScope) (*ProtectedWorldShard, error) {
	if a == nil || a.messages == nil || !route.Valid() || scope == nil {
		return nil, ErrInvalid
	}
	leases, err := newProtectedShardLeases(control, controlTable, a.messages.table, source, 0)
	if err != nil {
		return nil, err
	}
	return a.prepareLeasedWorldShard(ctx, client, leases, shard, owner, &leasedWorldShard{scope: scope, ownedRoute: route})
}

func (a *ProtectedWorldAppender) openLeasedWorldShard(ctx context.Context, client protectedWorldStreamClient, leases *protectedShardLeases, shard, owner string, routes map[channel.WorldChannelKey]worldruntime.ProtectedPublication) (*ProtectedWorldShard, error) {
	if len(routes) == 0 || len(routes) > ownedWorldShardRouteLimit {
		return nil, ErrInvalid
	}
	publishers := make(map[channel.WorldChannelKey]worldruntime.ProtectedPublication, len(routes))
	for route, publish := range routes {
		if !route.Valid() || publish == nil {
			return nil, ErrInvalid
		}
		publishers[route] = publish
	}
	return a.prepareLeasedWorldShard(ctx, client, leases, shard, owner, &leasedWorldShard{publishers: publishers})
}

func (a *ProtectedWorldAppender) prepareLeasedWorldShard(ctx context.Context, client protectedWorldStreamClient, leases *protectedShardLeases, shard, owner string, state *leasedWorldShard) (*ProtectedWorldShard, error) {
	if a == nil || !a.requireRouteGrant || a.messages == nil || ctx == nil || client == nil || leases == nil ||
		leases.sourceTable != a.messages.table || !validID(shard) || !validID(owner) {
		return nil, ErrInvalid
	}
	if err := a.verifyOwnedWorldShard(ctx, client, leases.streamARN, shard); err != nil {
		return nil, err
	}
	lease, err := leases.acquire(ctx, shard, owner, ownedWorldShardLeaseTerm)
	if err != nil {
		return nil, err
	}
	state.lease = lease
	return &ProtectedWorldShard{
		appender: a, client: client, streamARN: leases.streamARN, shardID: shard, owner: owner,
		after: lease.sequence, leased: state,
	}, nil
}

func (s *leasedWorldShard) deadline() time.Time {
	return time.Unix(0, s.lease.until).Add(-s.lease.issuer.clockSkew)
}

func (s *leasedWorldShard) refresh(ctx context.Context) error {
	left := time.Until(s.deadline())
	if left <= 0 {
		return ErrLeaseLost
	}
	if left > 2*requestBudget {
		return nil
	}
	l, err := s.lease.issuer.renew(ctx, s.lease, ownedWorldShardLeaseTerm)
	if err != nil {
		return err
	}
	s.lease = l
	return nil
}

func (s *leasedWorldShard) dispatch(ctx context.Context, a *ProtectedWorldAppender, wake ProtectedWorldWake) error {
	if s.scope != nil {
		if wake.Route != s.ownedRoute {
			return ErrInvalidWorldWake
		}
		return s.scope(ctx, wake.Route, wake.MessageID, func(call context.Context, publish worldruntime.ProtectedPublication) error {
			return s.dispatchOwned(call, a, wake, publish)
		})
	}
	publish := s.publishers[wake.Route]
	if publish == nil {
		return ErrInvalidWorldWake
	}
	return s.dispatchOwned(ctx, a, wake, publish)
}

func (s *leasedWorldShard) dispatchOwned(ctx context.Context, a *ProtectedWorldAppender, wake ProtectedWorldWake, publish worldruntime.ProtectedPublication) error {
	permit := &protectedShardPermit{appender: a, lease: s.lease, wake: &wake}
	c, err := a.claim(ctx, wake.Route, wake.MessageID, s.lease.owner, "pending", permit)
	if errors.Is(err, ErrNotClaimable) {
		c, err = a.claim(ctx, wake.Route, wake.MessageID, s.lease.owner, "claimed", permit)
	}
	if err == nil {
		err = a.publishOwned(ctx, c, publish)
	}
	return a.confirmDispatch(ctx, wake, err)
}

func (w *ProtectedWorldShard) storeCheckpoint(ctx context.Context, prior, next string) error {
	if w.leased == nil {
		return w.advanceCheckpoint(ctx, prior, next)
	}
	current := w.leased.lease
	if prior != current.sequence {
		return ErrInvalidWorldWake
	}
	updated, err := current.issuer.checkpoint(ctx, current, next)
	if err == nil {
		w.leased.lease = updated
	}
	return err
}
