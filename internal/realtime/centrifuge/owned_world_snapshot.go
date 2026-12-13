package centrifuge

import (
	"context"
	"time"

	upstream "github.com/centrifugal/centrifuge"

	"github.com/lqepoch/nexvox/internal/app/durablehistory"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// OwnedWorldSnapshot binds staged state to a broker position; it does not apply state to the client.
// OwnedWorldSnapshot 将暂存状态绑定到中间件位置，不替客户端应用状态。
type OwnedWorldSnapshot struct {
	Channel  string
	Position upstream.StreamPosition
	Messages []message.Envelope
	ticket   string
}

// Ticket returns the opaque recovery credential only for the new exact subscription attempt.
// Ticket 仅向新的确切订阅尝试返回不透明的恢复凭据。
func (s OwnedWorldSnapshot) Ticket() string { return s.ticket }

func (s OwnedWorldSnapshot) String() string   { return "[redacted owned World snapshot]" }
func (s OwnedWorldSnapshot) GoString() string { return s.String() }

// LoadOwnedWorldSnapshot must coherently recheck session, audience and history authority before returning.
// LoadOwnedWorldSnapshot 必须在返回之前一致复核会话、接收方与历史权限。
type LoadOwnedWorldSnapshot func(context.Context, identity.SessionReference, channel.WorldChannelKey, uint64, time.Time) (durablehistory.Page, error)

// PrepareOwnedWorldSnapshot first captures a body-free broker floor, then loads a whole authorized snapshot.
// PrepareOwnedWorldSnapshot 先取得不含正文的中间件下界，再读取完整的已授权快照。
// The client must still apply this staged result only to the current subscription attempt and deduplicate overlap by ID.
// 客户端只可向仍然有效的订阅尝试应用暂存结果，并按消息 ID 对重叠记录去重。
func (a *Adapter) PrepareOwnedWorldSnapshot(parent context.Context, ref identity.SessionReference, load LoadOwnedWorldSnapshot) (OwnedWorldSnapshot, error) {
	empty := OwnedWorldSnapshot{}
	if a == nil || a.recovery == nil || parent == nil || parent.Err() != nil || a.draining.Load() || load == nil {
		return empty, errWorldRecoveryFloor
	}
	r := a.recovery
	owner, complete := r.policy.acquire()
	if owner == nil {
		return empty, errWorldRecoveryFloor
	}
	defer complete()
	ctx, stop := context.WithTimeout(parent, 4*time.Second)
	defer stop()
	route := r.floors.route
	witness := r.floors.owner.Continuity(route)
	revision := witness.Revision()
	topic, err := worldruntime.AudienceTopic(route, revision)
	if err != nil {
		return empty, errWorldRecoveryFloor
	}
	current := func() bool {
		return witness.Current() && owner.Err() == nil && ctx.Err() == nil && !a.draining.Load() &&
			authorizeProtectedWorld(ctx, owner, r.policy, ref, upstream.SubscribeEvent{Channel: topic, Type: upstream.SubscriptionTypeStream}) == nil &&
			witness.Current()
	}
	if !current() {
		return empty, errWorldRecoveryFloor
	}
	top, err := a.node.History(topic, upstream.WithLimit(0))
	if err != nil || len(top.Publications) != 0 || top.Epoch == "" || !witness.Current() || ctx.Err() != nil || owner.Err() != nil {
		return empty, errWorldRecoveryFloor
	}
	through := time.Now()
	page, err := load(ctx, ref, route, revision, through)
	if err != nil || !completeOwnedSnapshotPage(page, through) {
		return empty, errWorldRecoveryFloor
	}
	if !witness.Current() || ctx.Err() != nil || owner.Err() != nil || a.draining.Load() {
		return empty, errWorldRecoveryFloor
	}
	ticket, err := r.floors.mint(ref, witness, top.StreamPosition, time.Now())
	if err != nil {
		return empty, errWorldRecoveryFloor
	}
	return OwnedWorldSnapshot{Channel: topic, Position: top.StreamPosition, Messages: append([]message.Envelope(nil), page.Messages...), ticket: ticket}, nil
}

func completeOwnedSnapshotPage(page durablehistory.Page, through time.Time) bool {
	if page.Next.ID.String() != "" || !page.Next.AcceptedAt.IsZero() || len(page.Messages) > 24 || through.IsZero() {
		return false
	}
	seen := make(map[message.ID]bool, len(page.Messages))
	for _, item := range page.Messages {
		if item.ID().String() == "" || item.AcceptedAt().IsZero() || item.AcceptedAt().After(through) || seen[item.ID()] {
			return false
		}
		seen[item.ID()] = true
	}
	return true
}
