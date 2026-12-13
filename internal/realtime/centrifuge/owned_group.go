package centrifuge

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	upstream "github.com/centrifugal/centrifuge"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const ownedGroupMaxActors = 16

// OwnedGroup binds a single exact typed route on an explicitly opted-in test adapter.
// OwnedGroup 在显式启用的测试适配器上绑定一个确切类型频道。
type OwnedGroup struct {
	route        channel.RoutingKey
	topic        string
	observe      func(context.Context, identity.ProtectedActor, channel.RoutingKey) (channel.GroupMembershipVersion, error)
	lease        time.Duration
	mu           sync.RWMutex
	removed      map[identity.UserID]struct{}
	stopped      bool
	fencedWrites atomic.Uint64
	observed     atomic.Uint64
	watched      map[identity.UserID]ownedGroupProof
	watchCancel  context.CancelFunc
	watchDone    chan struct{}
}

// NewOwnedGroup constructs a short-lived, non-renewing one-route fixture.
// NewOwnedGroup 构建一个短时、不自动续租的单频道测试实例。
func NewOwnedGroup(route channel.RoutingKey, observe func(context.Context, identity.ProtectedActor, channel.RoutingKey) (channel.GroupMembershipVersion, error), lease time.Duration) (*OwnedGroup, error) {
	switch route.Kind() {
	case channel.KindGuild, channel.KindAlliance, channel.KindParty, channel.KindRaid:
	default:
		return nil, errors.New("centrifuge: unsupported owned group")
	}
	wire, err := encodeTypedRoute(route)
	topic := "owned-group:" + wire
	if err != nil || len(topic) > maxChannelSize || observe == nil || lease <= 0 || lease > 5*time.Second {
		return nil, errors.New("centrifuge: invalid owned group")
	}
	return &OwnedGroup{route: route, topic: topic, observe: observe, lease: lease, removed: make(map[identity.UserID]struct{}), watched: make(map[identity.UserID]ownedGroupProof)}, nil
}

// Topic returns the isolated test topic, not a capability.
// Topic 返回隔离的测试主题，不代表授权。
func (g *OwnedGroup) Topic() string {
	if g == nil {
		return ""
	}
	return g.topic
}

func (g *OwnedGroup) fenceRemoval(actor identity.ProtectedActor) bool {
	if g == nil || actor.Tenant != g.route.Scope().Tenant() || actor.World != g.route.Scope().World() || actor.Account.String() == "" {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.fenceLocked(actor.Account)
}

func (g *OwnedGroup) fenceLocked(account identity.UserID) bool {
	if g.stopped {
		return false
	}
	if _, exists := g.removed[account]; !exists && len(g.removed) >= ownedGroupMaxActors {
		g.stopped = true
		return false
	}
	g.removed[account] = struct{}{}
	delete(g.watched, account)
	return true
}

// ObservedRemovals counts exact rechecks that found denial or replacement of a tracked grant.
// ObservedRemovals 统计确切复核后确认原授权被拒绝或替换的次数。
func (g *OwnedGroup) ObservedRemovals() uint64 {
	if g == nil {
		return 0
	}
	return g.observed.Load()
}

// FencedWrites counts observed local fixture dequeue denials, not broker drops or network frames.
// FencedWrites 仅统计观察到的本地测试出队拒绝，不统计中间件丢弃或网络帧。
func (g *OwnedGroup) FencedWrites() uint64 {
	if g == nil {
		return 0
	}
	return g.fencedWrites.Load()
}

type ownedGroupProof struct {
	actor   identity.ProtectedActor
	version channel.GroupMembershipVersion
	until   time.Time
}

func (g *OwnedGroup) allows(proof *ownedGroupProof, now time.Time) bool {
	if g == nil || proof == nil || !now.Before(proof.until) {
		return false
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	_, removed := g.removed[proof.actor.Account]
	return !g.stopped && !removed
}

func (g *OwnedGroup) deliver(proof *ownedGroupProof, now time.Time) bool {
	if g == nil || proof == nil || !now.Before(proof.until) {
		return false
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	current, ok := g.watched[proof.actor.Account]
	_, removed := g.removed[proof.actor.Account]
	return !g.stopped && !removed && ok && current.actor == proof.actor && current.version == proof.version
}

func (g *OwnedGroup) watch(owner context.Context, proof *ownedGroupProof) bool {
	if g == nil || owner == nil || owner.Err() != nil || proof == nil || !proof.version.Valid() {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	if _, removed := g.removed[proof.actor.Account]; g.stopped || removed || !now.Before(proof.until) {
		return false
	}
	for account, tracked := range g.watched {
		if !now.Before(tracked.until) {
			delete(g.watched, account)
		}
	}
	current, ok := g.watched[proof.actor.Account]
	if !ok && len(g.watched) >= ownedGroupMaxActors {
		return false
	}
	if ok && current.actor == proof.actor {
		if current.version != proof.version {
			g.fenceLocked(proof.actor.Account)
			return false
		}
		if current.until.After(proof.until) {
			return true
		}
	}
	g.watched[proof.actor.Account] = *proof
	if g.watchDone == nil {
		run, stop := context.WithCancel(owner)
		g.watchCancel, g.watchDone = stop, make(chan struct{})
		go g.recheck(run, g.watchDone)
	}
	return true
}

func (g *OwnedGroup) recheck(ctx context.Context, done chan struct{}) {
	defer close(done)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-tick.C:
			g.checkWatched(ctx, now)
		}
	}
}

func (g *OwnedGroup) checkWatched(ctx context.Context, now time.Time) {
	g.mu.Lock()
	selected := make([]ownedGroupProof, 0, len(g.watched))
	for account, tracked := range g.watched {
		if now.Before(tracked.until) {
			selected = append(selected, tracked)
		} else {
			delete(g.watched, account)
		}
	}
	g.mu.Unlock()
	for _, tracked := range selected {
		if ctx.Err() != nil {
			return
		}
		call, stop := context.WithTimeout(ctx, 200*time.Millisecond)
		version, err := g.observe(call, tracked.actor, g.route)
		current := call.Err() == nil && ctx.Err() == nil
		stop()
		denied := errors.Is(err, identity.ErrUnauthenticated) || err == nil && version != tracked.version
		if !current || !denied {
			continue
		}
		g.mu.Lock()
		live, present := g.watched[tracked.actor.Account]
		if present && live.actor == tracked.actor && live.version == tracked.version && time.Now().Before(live.until) && g.fenceLocked(tracked.actor.Account) {
			g.observed.Add(1)
		}
		g.mu.Unlock()
	}
}

func (g *OwnedGroup) stopWatching(ctx context.Context) error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	g.stopped = true
	stop, done := g.watchCancel, g.watchDone
	g.mu.Unlock()
	if stop != nil {
		stop()
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (g *OwnedGroup) admit(ctx, owner context.Context, ref identity.SessionReference, event upstream.SubscribeEvent) (*ownedGroupProof, error) {
	if g == nil || event.Channel != g.topic || event.Type != upstream.SubscriptionTypeStream ||
		event.Positioned || event.Recoverable || event.JoinLeave {
		return nil, upstream.ErrorPermissionDenied
	}
	start := time.Now()
	active, err := ref.Revalidate(ctx)
	if errors.Is(err, identity.ErrUnauthenticated) {
		return nil, upstream.DisconnectInvalidToken
	}
	scope := g.route.Scope()
	if err != nil || active.Actor.Tenant != scope.Tenant() || active.Actor.World != scope.World() ||
		owner.Err() != nil || ctx.Err() != nil {
		return nil, upstream.ErrorPermissionDenied
	}
	proof := &ownedGroupProof{actor: active.Actor, until: start.Add(g.lease)}
	if active.ExpiresAt.Before(proof.until) {
		proof.until = active.ExpiresAt
	}
	if !g.allows(proof, time.Now()) {
		return nil, upstream.ErrorPermissionDenied
	}
	version, err := g.observe(ctx, active.Actor, g.route)
	if err != nil || !version.Valid() || owner.Err() != nil || ctx.Err() != nil || !g.allows(proof, time.Now()) {
		return nil, upstream.ErrorPermissionDenied
	}
	proof.version = version
	return proof, nil
}

// PublishOwnedGroup is an opt-in test-provider operation, never a client permission.
// PublishOwnedGroup 是显式启用的测试提供方操作，绝不授予客户端权限。
func (a *Adapter) PublishOwnedGroup(ctx context.Context, group *OwnedGroup, payload []byte) error {
	if a == nil || ctx == nil || group == nil || a.ownedGroup != group {
		return errors.New("centrifuge: no owned group publisher")
	}
	return a.publishJSON(ctx, group.topic, nil, payload)
}
