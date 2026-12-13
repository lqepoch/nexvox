package worldruntime

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// AudienceObservation is one independently read exact-route grant, not publish authority.
// AudienceObservation 表示一次独立读取的确切路由授权，不授予发布权限。
type AudienceObservation struct {
	Revision uint64
	Enabled  bool
	Started  time.Time
}

// AudienceReader reads one route without reusing stale external observations.
// AudienceReader 读取单个路由，不复用过期的外部观察。
type AudienceReader func(context.Context, channel.WorldChannelKey) (AudienceObservation, error)

// AudienceConfig bounds one route owner's polling rate, read budget, and local delivery lease.
// AudienceConfig 限制单路由所有者的轮询频率、读取预算和本地投递租约。
type AudienceConfig struct {
	Refresh time.Duration
	Timeout time.Duration
	Lease   time.Duration
}

type audienceGeneration struct {
	revision uint64
}

type audienceLease struct {
	generation *audienceGeneration
	expires    time.Time
}

// AudienceContinuity is an opaque, local witness of uninterrupted observation of one viewer revision.
// AudienceContinuity 是对单一接收方版本持续观测的进程内不透明见证。
type AudienceContinuity struct {
	owner      *AudienceOwner
	generation *audienceGeneration
}

// Revision returns the witnessed revision, not an independent authorization decision.
// Revision 返回见证的版本，不独立授予权限。
func (w AudienceContinuity) Revision() uint64 {
	if w.generation == nil {
		return 0
	}
	return w.generation.revision
}

// Current checks that this witness has never crossed a route change, outage or expired local lease.
// Current 校验本见证未跨越路由变化、不可用窗口或过期的本地租约。
func (w AudienceContinuity) Current() bool {
	if w.owner == nil || w.generation == nil {
		return false
	}
	return w.owner.Continuity(w.owner.route) == w
}

// AudienceOwner serves an atomic, local-only audience snapshot for one exact route.
// AudienceOwner 为一个确切路由提供原子的仅本地接收方快照。
type AudienceOwner struct {
	route   channel.WorldChannelKey
	ctx     context.Context
	done    chan struct{}
	current atomic.Pointer[audienceLease]
}

// StartAudience starts one serial provider reader, with no initial implicit permission.
// StartAudience 启动一个串行提供方读取器，启动时无隐式授权。
func StartAudience(ctx context.Context, route channel.WorldChannelKey, read AudienceReader, cfg AudienceConfig) (*AudienceOwner, error) {
	if ctx == nil || ctx.Err() != nil || !route.Valid() || read == nil ||
		cfg.Refresh < 100*time.Millisecond || cfg.Timeout <= 0 ||
		cfg.Lease > 5*time.Second || cfg.Refresh >= cfg.Lease || cfg.Timeout >= cfg.Lease-cfg.Refresh {
		return nil, errors.New("invalid protected audience owner configuration")
	}
	owner := &AudienceOwner{route: route, ctx: ctx, done: make(chan struct{})}
	go owner.refresh(read, cfg)
	return owner, nil
}

// MatchesScope reports the owner's fixed route scope, not its current grant.
// MatchesScope 报告所有者的固定路由范围，不表示当前授权。
func (o *AudienceOwner) MatchesScope(scope channel.ChannelScope) bool {
	return o != nil && scope.Valid() && scope.Tenant() == o.route.Tenant() && scope.World() == o.route.World()
}

// MatchesRoute reports the exact route owned by this reader, regardless of current availability.
// MatchesRoute 返回此读取器拥有的确切路由，与当前可用性无关。
func (o *AudienceOwner) MatchesRoute(route channel.WorldChannelKey) bool {
	return o != nil && route.Valid() && route == o.route
}

// Revision returns zero without current authority and never calls the provider.
// Revision 在没有当前授权时返回零，且不会调用提供方。
func (o *AudienceOwner) Revision(route channel.WorldChannelKey) uint64 {
	return o.Continuity(route).Revision()
}

// Continuity witnesses exact local audience freshness without any provider round trip.
// Continuity 在不访问提供方的情况下见证确切的本地接收方新鲜度。
func (o *AudienceOwner) Continuity(route channel.WorldChannelKey) AudienceContinuity {
	if o == nil || route != o.route || o.ctx.Err() != nil {
		return AudienceContinuity{}
	}
	state := o.current.Load()
	if state == nil || !time.Now().Before(state.expires) {
		return AudienceContinuity{}
	}
	return AudienceContinuity{owner: o, generation: state.generation}
}

// Done closes after the serial reader exits.
// Done 在串行读取器退出后关闭。
func (o *AudienceOwner) Done() <-chan struct{} { return o.done }

func (o *AudienceOwner) refresh(read AudienceReader, cfg AudienceConfig) {
	defer close(o.done)
	defer o.current.Store(nil)
	ticker := time.NewTicker(cfg.Refresh)
	defer ticker.Stop()
	var high uint64
	var enabled, contradictory bool
	for o.ctx.Err() == nil {
		before := time.Now()
		ctx, cancel := context.WithTimeout(o.ctx, cfg.Timeout)
		deadline, _ := ctx.Deadline()
		next, err := read(ctx, o.route)
		now := time.Now()
		usable := err == nil && ctx.Err() == nil && now.Before(deadline) &&
			next.Revision > 0 && !next.Started.Before(before) && !next.Started.After(now)
		cancel()
		if usable && next.Revision >= high {
			switch {
			case next.Revision > high:
				high, enabled, contradictory = next.Revision, next.Enabled, false
			case next.Enabled != enabled:
				contradictory = true
			}
		}
		expires := next.Started.Add(cfg.Lease)
		if usable && next.Revision == high && enabled && !contradictory && now.Before(expires) {
			prior := o.current.Load()
			var generation *audienceGeneration
			if prior != nil && now.Before(prior.expires) && prior.generation.revision == high {
				generation = prior.generation
			} else {
				generation = &audienceGeneration{revision: high}
			}
			o.current.Store(&audienceLease{generation: generation, expires: expires})
		} else {
			o.current.Store(nil)
		}
		select {
		case <-o.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
