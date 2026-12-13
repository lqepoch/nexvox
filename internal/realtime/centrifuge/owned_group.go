package centrifuge

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	upstream "github.com/centrifugal/centrifuge"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const ownedGroupMaxActors = 16

// OwnedGroup owns bounded membership watches for a fixed fixture or an exact event scope.
// OwnedGroup 为固定测试频道或确切活动范围持有有界成员权限观测。
type OwnedGroup struct {
	route        channel.RoutingKey
	topic        string
	eventScope   channel.ChannelScope
	observe      func(context.Context, identity.ProtectedActor, channel.RoutingKey) (channel.GroupMembershipVersion, error)
	lease        time.Duration
	renew        bool
	lastStamp    uint64
	mu           sync.RWMutex
	removed      map[ownedGroupSubject]time.Time
	stopped      bool
	fencedWrites atomic.Uint64
	observed     atomic.Uint64
	watched      map[ownedGroupSubject]ownedGroupProof
	watchCancel  context.CancelFunc
	watchDone    chan struct{}
}

// NewOwnedGroup constructs a short-lived, non-renewing one-route fixture.
// NewOwnedGroup 构建一个短时、不自动续租的单频道测试实例。
func NewOwnedGroup(route channel.RoutingKey, observe func(context.Context, identity.ProtectedActor, channel.RoutingKey) (channel.GroupMembershipVersion, error), lease time.Duration) (*OwnedGroup, error) {
	return newOwnedGroup(route, observe, lease, false)
}

// NewRenewingOwnedGroup permits bounded refresh of one unchanged signed membership.
// NewRenewingOwnedGroup 允许对未变化的签名成员授权进行有界续租。
func NewRenewingOwnedGroup(route channel.RoutingKey, observe func(context.Context, identity.ProtectedActor, channel.RoutingKey) (channel.GroupMembershipVersion, error), lease time.Duration) (*OwnedGroup, error) {
	if lease < 400*time.Millisecond {
		return nil, errors.New("centrifuge: renewal budget exceeds owned group lease")
	}
	return newOwnedGroup(route, observe, lease, true)
}

func newOwnedGroup(route channel.RoutingKey, observe func(context.Context, identity.ProtectedActor, channel.RoutingKey) (channel.GroupMembershipVersion, error), lease time.Duration, renew bool) (*OwnedGroup, error) {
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
	return &OwnedGroup{route: route, topic: topic, observe: observe, lease: lease, renew: renew, removed: make(map[ownedGroupSubject]time.Time), watched: make(map[ownedGroupSubject]ownedGroupProof)}, nil
}

// NewTimedEventGroups opts one exact world into the shared scoped event authority.
// NewTimedEventGroups 为一个确切世界启用共享的活动频道权限。
func NewTimedEventGroups(scope channel.ChannelScope, observe func(context.Context, identity.ProtectedActor, channel.RoutingKey) (channel.GroupMembershipVersion, error), lease time.Duration) (*OwnedGroup, error) {
	if !scope.Valid() || observe == nil || lease < 400*time.Millisecond || lease > 5*time.Second {
		return nil, errors.New("centrifuge: invalid timed event owner")
	}
	return &OwnedGroup{eventScope: scope, observe: observe, lease: lease, renew: true,
		removed: make(map[ownedGroupSubject]time.Time), watched: make(map[ownedGroupSubject]ownedGroupProof)}, nil
}

const timedEventPrefix = "timed-event:"

// TimedEventTopic encodes an event's immutable identity, never its display label or authority.
// TimedEventTopic 编码活动不可变标识，不包含显示名称或权限。
func TimedEventTopic(route channel.RoutingKey) (string, error) {
	if !route.Valid() || route.Kind() != channel.KindEvent {
		return "", channel.ErrInvalidID
	}
	scope := route.Scope()
	topic := timedEventPrefix + "v1:" + scope.Tenant().String() + ":" + scope.World().String() + ":" + route.ID().String()
	if len(topic) > maxChannelSize {
		return "", channel.ErrInvalidID
	}
	return topic, nil
}

func (g *OwnedGroup) scope() channel.ChannelScope {
	if g != nil && g.eventScope.Valid() {
		return g.eventScope
	}
	if g != nil {
		return g.route.Scope()
	}
	return channel.ChannelScope{}
}

func (g *OwnedGroup) resolve(topic string) (channel.RoutingKey, bool) {
	if g == nil || topic == "" {
		return channel.RoutingKey{}, false
	}
	if g.route.Valid() && topic == g.topic {
		return g.route, true
	}
	wire, ok := strings.CutPrefix(topic, timedEventPrefix)
	if !ok || !g.eventScope.Valid() {
		return channel.RoutingKey{}, false
	}
	parts := strings.SplitN(wire, ":", 4)
	if len(parts) != 4 || parts[0] != "v1" {
		return channel.RoutingKey{}, false
	}
	route, err := channel.ParseWorldRoutingKey(channel.KindEvent, parts[1], parts[2], parts[3])
	if err != nil || route.Scope() != g.eventScope {
		return channel.RoutingKey{}, false
	}
	canonical, err := TimedEventTopic(route)
	return route, err == nil && canonical == topic
}

func (g *OwnedGroup) wireFor(route channel.RoutingKey) (string, bool) {
	if g == nil || !route.Valid() {
		return "", false
	}
	if route == g.route && g.topic != "" {
		return g.topic, true
	}
	if route.Scope() != g.eventScope {
		return "", false
	}
	topic, err := TimedEventTopic(route)
	return topic, err == nil
}

func (g *OwnedGroup) matches(topic string) bool {
	_, ok := g.resolve(topic)
	return ok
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
	return g.fenceLocked(ownedGroupSubject{g.route, actor.Account}, time.Now())
}

type ownedGroupSubject struct {
	route   channel.RoutingKey
	account identity.UserID
}

func (g *OwnedGroup) fenced(subject ownedGroupSubject, now time.Time) bool {
	until, exists := g.removed[subject]
	return exists && (until.IsZero() || now.Before(until))
}

func (g *OwnedGroup) fenceLocked(subject ownedGroupSubject, now time.Time) bool {
	if g.stopped {
		return false
	}
	g.pruneGroupDenials(now)
	if _, exists := g.removed[subject]; !exists && len(g.removed) >= ownedGroupMaxActors {
		if subject.route.Kind() != channel.KindEvent {
			g.stopped = true
		}
		return false
	}
	var until time.Time
	if subject.route.Kind() == channel.KindEvent {
		// Quarantine any in-flight old observation for the maximum grant lease.
		// 以最长授权租期隔离仍在途的旧观测。
		until = now.Add(g.lease)
	}
	g.removed[subject] = until
	delete(g.watched, subject)
	return true
}

func (g *OwnedGroup) pruneGroupDenials(now time.Time) {
	for key, until := range g.removed {
		if !until.IsZero() && !now.Before(until) {
			delete(g.removed, key)
		}
	}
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
	route        channel.RoutingKey
	actor        identity.ProtectedActor
	version      channel.GroupMembershipVersion
	until        time.Time
	sessionUntil time.Time
	hardUntil    time.Time
	stamp        uint64
}

func (g *OwnedGroup) proofSubject(p *ownedGroupProof) ownedGroupSubject {
	route := p.route
	if !route.Valid() {
		route = g.route
	}
	return ownedGroupSubject{route, p.actor.Account}
}

func (g *OwnedGroup) allows(proof *ownedGroupProof, now time.Time) bool {
	if g == nil || proof == nil || !now.Before(proof.until) {
		return false
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	return !g.stopped && !g.fenced(g.proofSubject(proof), now)
}

func (g *OwnedGroup) deliver(proof *ownedGroupProof, now time.Time) bool {
	if g == nil || proof == nil {
		return false
	}
	subject := g.proofSubject(proof)
	if subject.route.Kind() == channel.KindEvent &&
		(!proof.version.ValidAt(subject.route.Kind(), now) || proof.hardUntil.IsZero() || !now.Before(proof.hardUntil)) {
		g.expireEventStamp(subject, proof, now)
		return false
	}
	until := proof.until
	if g.renew {
		until = proof.sessionUntil
	}
	if !now.Before(until) {
		return false
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	current, ok := g.watched[subject]
	return !g.stopped && !g.fenced(subject, now) && proof.version.ValidAt(subject.route.Kind(), now) && ok && current.actor == proof.actor && current.version == proof.version &&
		current.stamp == proof.stamp && now.Before(current.until)
}

func (g *OwnedGroup) expireEventStamp(subject ownedGroupSubject, proof *ownedGroupProof, now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	current, ok := g.watched[subject]
	if ok && current.stamp == proof.stamp && current.actor == proof.actor && current.version == proof.version {
		g.fenceLocked(subject, now)
	}
}

func (g *OwnedGroup) watch(owner context.Context, proof *ownedGroupProof) bool {
	if g == nil || owner == nil || owner.Err() != nil || proof == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	subject := g.proofSubject(proof)
	if g.stopped || g.fenced(subject, now) || !now.Before(proof.until) || !proof.version.ValidAt(subject.route.Kind(), now) ||
		(g.eventScope.Valid() && (subject.route.Kind() != channel.KindEvent || subject.route.Scope() != g.eventScope ||
			proof.hardUntil.IsZero() || !now.Before(proof.hardUntil) || proof.actor.Tenant != g.eventScope.Tenant() || proof.actor.World != g.eventScope.World())) {
		return false
	}
	for account, tracked := range g.watched {
		if !now.Before(tracked.until) {
			delete(g.watched, account)
		}
	}
	current, ok := g.watched[subject]
	slots := len(g.watched)
	if g.eventScope.Valid() {
		// Active and quarantined event grants share capacity, so one route cannot fill a second tombstone pool.
		// 活动中和隔离中的活动授权共享容量，避免单个路由耗尽第二个拒绝池。
		g.pruneGroupDenials(now)
		slots += len(g.removed)
	}
	if !ok && slots >= ownedGroupMaxActors {
		return false
	}
	if ok && current.actor == proof.actor {
		if current.version != proof.version {
			g.fenceLocked(subject, now)
			return false
		}
		proof.stamp = current.stamp
		if !current.hardUntil.IsZero() && current.hardUntil.Before(proof.hardUntil) {
			proof.hardUntil = current.hardUntil
		}
		current.hardUntil = proof.hardUntil
		current.until = maxGroupTime(current.until, proof.until)
		if !current.hardUntil.IsZero() && current.hardUntil.Before(current.until) {
			current.until = current.hardUntil
		}
		current.sessionUntil = maxGroupTime(current.sessionUntil, proof.sessionUntil)
		g.watched[subject] = current
	} else {
		if g.lastStamp == math.MaxUint64 {
			g.stopped = true
			return false
		}
		g.lastStamp++
		proof.stamp = g.lastStamp
		g.watched[subject] = *proof
	}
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
		start := time.Now()
		call, stop := context.WithTimeout(ctx, 200*time.Millisecond)
		deadline, _ := call.Deadline()
		subject := g.proofSubject(&tracked)
		version, err := g.observe(call, tracked.actor, subject.route)
		now := time.Now()
		current := call.Err() == nil && ctx.Err() == nil && !now.Before(start) && now.Before(deadline)
		stop()
		denied := errors.Is(err, identity.ErrUnauthenticated) || err == nil && (version != tracked.version || !version.ValidAt(subject.route.Kind(), now))
		if !current || !denied && (!g.renew || err != nil) {
			continue
		}
		g.mu.Lock()
		live, present := g.watched[subject]
		if !g.stopped && present && live.actor == tracked.actor && live.version == tracked.version &&
			live.stamp == tracked.stamp && time.Now().Before(live.until) {
			if denied {
				if g.fenceLocked(subject, now) {
					g.observed.Add(1)
				}
			} else {
				// Only the unchanged, still-live watch can renew; an expired stamp cannot revive.
				// 仅未变化且仍有效的监视项可续租；过期观测编号不可恢复。
				until := start.Add(g.lease)
				if live.sessionUntil.Before(until) {
					until = live.sessionUntil
				}
				if !live.hardUntil.IsZero() && live.hardUntil.Before(until) {
					until = live.hardUntil
				}
				live.until = maxGroupTime(live.until, until)
				g.watched[subject] = live
			}
		}
		g.mu.Unlock()
	}
}

func maxGroupTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return b
	}
	return a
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
	route, selected := g.resolve(event.Channel)
	if !selected || event.Type != upstream.SubscriptionTypeStream ||
		event.Positioned || event.Recoverable || event.JoinLeave {
		return nil, upstream.ErrorPermissionDenied
	}
	start := time.Now()
	active, err := ref.Revalidate(ctx)
	if errors.Is(err, identity.ErrUnauthenticated) {
		return nil, upstream.DisconnectInvalidToken
	}
	scope := route.Scope()
	if err != nil || active.Actor.Tenant != scope.Tenant() || active.Actor.World != scope.World() ||
		owner.Err() != nil || ctx.Err() != nil {
		return nil, upstream.ErrorPermissionDenied
	}
	proof := &ownedGroupProof{route: route, actor: active.Actor, until: start.Add(g.lease), sessionUntil: active.ExpiresAt}
	if active.ExpiresAt.Before(proof.until) {
		proof.until = active.ExpiresAt
	}
	if !g.allows(proof, time.Now()) {
		return nil, upstream.ErrorPermissionDenied
	}
	version, err := g.observe(ctx, active.Actor, route)
	observed := time.Now()
	if err != nil || !version.ValidAt(route.Kind(), observed) || owner.Err() != nil || ctx.Err() != nil || !g.allows(proof, observed) {
		return nil, upstream.ErrorPermissionDenied
	}
	proof.version = version
	if !version.EventUntil.IsZero() {
		// Convert the observed wall deadline into a local monotonic bound; another grant cannot extend this stamp.
		// 将观测到的墙钟截止时间转换为本地单调时限；其他授权不能延长此观测编号。
		proof.hardUntil = observed.Add(version.EventUntil.Sub(observed))
		if proof.hardUntil.Before(proof.until) {
			proof.until = proof.hardUntil
		}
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
