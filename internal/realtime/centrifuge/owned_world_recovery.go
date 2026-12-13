package centrifuge

import (
	"context"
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
	Route channel.WorldChannelKey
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
	if event.FrameType != protocol.FrameTypeSubscribe {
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
	if event.Channel == "" || event.Channel != floor.topic {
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
