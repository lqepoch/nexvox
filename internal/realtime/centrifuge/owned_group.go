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
	authorize    func(context.Context, identity.ProtectedActor, channel.RoutingKey) error
	lease        time.Duration
	mu           sync.RWMutex
	removed      map[identity.UserID]struct{}
	stopped      bool
	fencedWrites atomic.Uint64
}

// NewOwnedGroup constructs a short-lived, non-renewing one-route fixture.
// NewOwnedGroup 构建一个短时、不自动续租的单频道测试实例。
func NewOwnedGroup(route channel.RoutingKey, authorize func(context.Context, identity.ProtectedActor, channel.RoutingKey) error, lease time.Duration) (*OwnedGroup, error) {
	switch route.Kind() {
	case channel.KindGuild, channel.KindAlliance, channel.KindParty, channel.KindRaid:
	default:
		return nil, errors.New("centrifuge: unsupported owned group")
	}
	wire, err := encodeTypedRoute(route)
	topic := "owned-group:" + wire
	if err != nil || len(topic) > maxChannelSize || authorize == nil || lease <= 0 || lease > 5*time.Second {
		return nil, errors.New("centrifuge: invalid owned group")
	}
	return &OwnedGroup{route: route, topic: topic, authorize: authorize, lease: lease, removed: make(map[identity.UserID]struct{})}, nil
}

// Topic returns the isolated test topic, not a capability.
// Topic 返回隔离的测试主题，不代表授权。
func (g *OwnedGroup) Topic() string {
	if g == nil {
		return ""
	}
	return g.topic
}

// FenceRemoval locally closes this actor's write gate after a trusted owner observes removal.
// FenceRemoval 在可信方观察到移除后关闭该主体的本地写出栅栏。
func (g *OwnedGroup) FenceRemoval(actor identity.ProtectedActor) bool {
	if g == nil || actor.Tenant != g.route.Scope().Tenant() || actor.World != g.route.Scope().World() || actor.Account.String() == "" {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped {
		return false
	}
	if _, exists := g.removed[actor.Account]; !exists && len(g.removed) >= ownedGroupMaxActors {
		g.stopped = true
		return false
	}
	g.removed[actor.Account] = struct{}{}
	return true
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
	actor identity.ProtectedActor
	until time.Time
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
	if !g.allows(proof, time.Now()) || g.authorize(ctx, active.Actor, g.route) != nil ||
		owner.Err() != nil || ctx.Err() != nil || !g.allows(proof, time.Now()) {
		return nil, upstream.ErrorPermissionDenied
	}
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
