package centrifuge

import (
	"context"
	"errors"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const (
	ownedWorldReplayLimit = 16
	ownedWorldHistorySize = 64
	ownedWorldHistoryTTL  = 20 * time.Second
)

// OwnedNativeRecoveryConfig opts only one exclusively owned local World route into native recovery.
// OwnedNativeRecoveryConfig 仅为一个独占自有的本地世界频道启用原生恢复。
type OwnedNativeRecoveryConfig struct {
	Route              channel.WorldChannelKey
	SharedPositionSync bool
}

// Use the shorter position-only cadence strictly inside an owned short-lived fixture.
// 短周期只适用于自有短会话测试环境的位置检查。
func configureOwnedWorldPositionSync(cfg *upstream.Config, route channel.WorldChannelKey) {
	cfg.ClientPresenceUpdateInterval = 500 * time.Millisecond
	cfg.ClientChannelPositionCheckDelay = 3 * time.Second
	cfg.GetChannelMediumOptions = func(topic string) upstream.ChannelMediumOptions {
		exact, _, err := worldruntime.ParseAudienceTopic(topic)
		return upstream.ChannelMediumOptions{SharedPositionSync: err == nil && exact == route}
	}
}

type ownedNativeRecovery struct {
	floors *ownedWorldRecoveryFloors
	policy ProtectedWorldConfig
}

func (r *ownedNativeRecovery) command(client *upstream.Client, cmd *protocol.Command) error {
	if rejectUnapprovedProtectedRecovery(cmd) == nil {
		return nil
	}
	if client == nil || cmd == nil || cmd.Connect != nil || cmd.Subscribe == nil {
		return upstream.ErrorPermissionDenied
	}
	req := cmd.Subscribe
	connected, ok := client.Context().Value(subjectKey{}).(connectionSubject)
	if !ok || connected.delivery == nil || !req.Recover || req.JoinLeave ||
		!connected.delivery.registration.Load().LocallyFresh() {
		return upstream.ErrorPermissionDenied
	}
	floor, err := r.floors.inspect(req.Token, connected.reference, req.Channel,
		upstream.StreamPosition{Epoch: req.Epoch, Offset: req.Offset}, time.Now())
	if err != nil || !connected.delivery.recovery.CompareAndSwap(nil, &floor) {
		// A new permission cannot make already queued replies on this connection valid again.
		// 新授权不能让此连接上已经排队的旧响应重新变得有效。
		return upstream.ErrorPermissionDenied
	}
	return nil
}

func (r *ownedNativeRecovery) supports(topic string) bool {
	route, revision, err := worldruntime.ParseAudienceTopic(topic)
	return err == nil && route == r.floors.route && r.floors.owner.Revision(route) == revision
}

func (r *ownedNativeRecovery) write(client *upstream.Client, event upstream.TransportWriteEvent) bool {
	if event.FrameType != protocol.FrameTypeSubscribe && event.FrameType != protocol.FrameTypeHistory {
		return true
	}
	connected, ok := client.Context().Value(subjectKey{}).(connectionSubject)
	if !ok || connected.delivery == nil {
		return false
	}
	floor := connected.delivery.recovery.Load()
	if floor == nil {
		// No recovery command was admitted. This also allows native denial replies.
		// 未准入恢复命令。此路径也允许原生拒绝响应。
		return true
	}
	if event.Channel == "" || event.Channel != floor.topic ||
		(event.FrameType == protocol.FrameTypeHistory && !client.IsSubscribed(event.Channel)) {
		return false
	}
	return r.supports(event.Channel) && connected.delivery.registration.Load().LocallyFresh() &&
		floor.permits(connected.reference, event.Channel, floor.position, time.Now())
}

// IssueOwnedWorldRecoveryFloor is an in-process, owned-profile authorization operation, not a public endpoint.
// IssueOwnedWorldRecoveryFloor 是自有配置下的进程内授权操作，不是公网端点。
func (a *Adapter) IssueOwnedWorldRecoveryFloor(ctx context.Context, ref identity.SessionReference) (string, error) {
	if a == nil || a.recovery == nil || ctx == nil || ctx.Err() != nil || a.draining.Load() {
		return "", errWorldRecoveryFloor
	}
	r := a.recovery
	owner, complete := r.policy.acquire()
	if owner == nil {
		return "", errWorldRecoveryFloor
	}
	defer complete()
	ctx, cancel := context.WithTimeout(ctx, policyTimeout)
	defer cancel()
	witness := r.floors.owner.Continuity(r.floors.route)
	topic, err := worldruntime.AudienceTopic(r.floors.route, witness.Revision())
	if err != nil || authorizeProtectedWorld(ctx, owner, r.policy, ref,
		upstream.SubscribeEvent{Channel: topic, Type: upstream.SubscriptionTypeStream}) != nil {
		return "", errWorldRecoveryFloor
	}
	top, err := a.node.History(topic, upstream.WithLimit(0))
	if err != nil || len(top.Publications) != 0 || !witness.Current() || ctx.Err() != nil || owner.Err() != nil || a.draining.Load() {
		return "", errWorldRecoveryFloor
	}
	return r.floors.mint(ref, witness, top.StreamPosition, time.Now())
}

// history reads only a forward page inside the admitted per-connection native recovery bound.
// history 只读取已准入的当前连接原生恢复下界之后的有界正向页。
func (r *ownedNativeRecovery) history(client *upstream.Client, connected connectionSubject, event upstream.HistoryEvent,
	budget *operationBucket, read tradeHistoryReader,
) (upstream.HistoryReply, error) {
	filter := event.Filter
	if client == nil || connected.delivery == nil || filter.Since == nil || filter.Reverse ||
		filter.Limit < 1 || filter.Limit > ownedWorldReplayLimit || !client.IsSubscribed(event.Channel) {
		return upstream.HistoryReply{}, upstream.ErrorPermissionDenied
	}
	floor := connected.delivery.recovery.Load()
	fresh := func() bool {
		return floor != nil && connected.delivery.registration.Load().LocallyFresh() &&
			r.supports(event.Channel) && client.IsSubscribed(event.Channel) &&
			floor.permits(connected.reference, event.Channel, *filter.Since, time.Now())
	}
	if !fresh() {
		return upstream.HistoryReply{}, upstream.ErrorPermissionDenied
	}
	if !budget.take(time.Now) {
		return upstream.HistoryReply{}, upstream.ErrorTooManyRequests
	}
	owner, complete := r.policy.acquire()
	if owner == nil {
		return upstream.HistoryReply{}, upstream.ErrorPermissionDenied
	}
	defer complete()
	ctx, stop := context.WithTimeout(client.Context(), policyTimeout)
	defer stop()
	sub := upstream.SubscribeEvent{Channel: event.Channel, Type: upstream.SubscriptionTypeStream}
	authorized := func() bool {
		return fresh() && authorizeProtectedWorld(ctx, owner, r.policy, connected.reference, sub) == nil && fresh()
	}
	if !authorized() {
		return upstream.HistoryReply{}, upstream.ErrorPermissionDenied
	}
	result, err := read(event.Channel, filter)
	if !authorized() {
		return upstream.HistoryReply{}, upstream.ErrorPermissionDenied
	}
	if errors.Is(err, upstream.ErrorUnrecoverablePosition) {
		return upstream.HistoryReply{}, upstream.ErrorUnrecoverablePosition
	}
	if err != nil {
		return upstream.HistoryReply{}, upstream.ErrorInternal
	}
	if !ownedHistoryContiguous(result, *filter.Since, filter.Limit) {
		return upstream.HistoryReply{}, upstream.ErrorUnrecoverablePosition
	}
	// Supplying a nonnil Result prevents the native handler from performing a second unguarded read.
	// 提供非空 Result 可阻止原生处理器自行执行第二次未受护栏约束的读取。
	return upstream.HistoryReply{Result: &result}, nil
}

func ownedHistoryContiguous(result upstream.HistoryResult, from upstream.StreamPosition, limit int) bool {
	if result.Epoch != from.Epoch || result.Offset < from.Offset || len(result.Publications) > limit {
		return false
	}
	last := from.Offset
	for _, publication := range result.Publications {
		if publication == nil || last == ^uint64(0) || publication.Offset != last+1 || publication.Offset > result.Offset {
			return false
		}
		last = publication.Offset
	}
	return last == result.Offset || len(result.Publications) == limit
}
