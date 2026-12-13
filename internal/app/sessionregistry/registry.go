// Package sessionregistry owns bounded local connection bookkeeping and revocation notifications.
// Package sessionregistry 管理有界的本地连接记录及撤销通知。
package sessionregistry

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/domain/session"
)

var (
	// ErrInvalid rejects malformed identities, session metadata, or registry configuration.
	// ErrInvalid 拒绝格式错误的身份、会话元数据或注册表配置。
	ErrInvalid = errors.New("invalid session registry input")
	// ErrUnavailable means current generation or notification state could not be confirmed.
	// ErrUnavailable 表示无法确认当前代次或通知状态。
	ErrUnavailable = errors.New("session registry authority unavailable")
	// ErrInactive means the admission is expired, released, or generation-fenced.
	// ErrInactive 表示准入已过期、已释放或被代次栅栏拒绝。
	ErrInactive = errors.New("session no longer current")
	// ErrCapacity means the registration cannot be admitted without exceeding a hard cap.
	// ErrCapacity 表示准入会超过连接硬上限。
	ErrCapacity = errors.New("session registry capacity exhausted")
	// ErrDuplicate means this principal already has that connection identifier reserved.
	// ErrDuplicate 表示该主体已保留此连接标识。
	ErrDuplicate = errors.New("session registry duplicate connection")
)

const (
	maxGlobal   = 4096
	maxPerActor = 64
	maxNotify   = 64
	maxTimeout  = 3 * time.Second
	maxRetry    = time.Minute
)

// Principal is an immutable tenant and canonical local account key.
// Principal 是不可变的租户与规范本地账户键。
type Principal struct {
	tenant channel.TenantID
	user   message.ID
}

// NewPrincipal validates identifiers, but does not authenticate the caller.
// NewPrincipal 校验标识符，但不认证调用方。
func NewPrincipal(tenant channel.TenantID, verifiedLocalUser string) (Principal, error) {
	user, err := message.ParseID(verifiedLocalUser)
	if err != nil || tenant.String() == "" {
		return Principal{}, ErrInvalid
	}
	return Principal{tenant: tenant, user: user}, nil
}

// Tenant returns the exact principal namespace.
// Tenant 返回主体的确切命名空间。
func (p Principal) Tenant() channel.TenantID { return p.tenant }

// User returns the canonical local account identifier.
// User 返回规范本地账户标识。
func (p Principal) User() string { return p.user.String() }

// GenerationAuthority returns current, monotonic, tenant-scoped revocation state.
// GenerationAuthority 返回当前、单调且限定于租户的撤销状态。
// It must honor cancellation and never replace unavailable authority with cached old facts.
// 实现须响应取消，且不得用过期缓存替代不可用的权威状态。
type GenerationAuthority interface {
	CurrentGeneration(context.Context, Principal) (session.Generation, error)
}

// Notify accepts a revocation notification for one already-owned physical connection.
// Notify 接收针对一个已由宿主管理的物理连接的撤销通知。
// It must be bounded, context-aware, and idempotent; nil acknowledges notice, not closure.
// 它必须有界、响应上下文且幂等；返回 nil 表示接收通知，而非连接已关闭。
type Notify func(context.Context) error

// Config sets hard local capacity and bounded operation/notification budgets.
// Config 设置本地容量硬上限、操作及通知时限。
type Config struct {
	GlobalLimit      int
	PerUserLimit     int
	ConcurrentNotify int
	Timeout          time.Duration
	RetryDelay       time.Duration
	// FreshnessLease optionally bounds local use of each admitted registration without a fresh authority read.
	// FreshnessLease 可选限制每次已准入登记在缺少新权威读取时的本地使用时间。
	FreshnessLease time.Duration
	// Now provides a trusted wall-clock sample; rollback suspends local validation.
	// It runs without the registry lock and should return promptly. A delayed
	// sample older than a concurrently committed sample is conservatively rejected.
	// Now 提供可信墙钟采样；时钟倒退时暂停本地校验。
	// 此函数无锁调用，应及时返回；若采样因延迟早于已提交的并发采样，保守拒绝。
	Now func() time.Time
}

type group struct {
	rotation    *list.Element
	expiration  *list.Element
	observedBan observedBanPolicy
	floor       session.Generation
	items       map[message.ID]*entry
}

type entry struct {
	principal Principal
	id        message.ID
	lifetime  session.Session
	notify    Notify

	provisional bool
	fenced      bool
	notifying   bool
	released    bool
	nextAttempt time.Time
	freshUntil  time.Time
}

// Registry stores bounded local, non-durable connection state. Its shared clock
// floor covers observed samples only and resets on restart. Until catch-up,
// reconciliation may leave physical notifications pending across the process
// while independently verified generation fences persist. Already-issued
// cleanup may finish; clock uncertainty is not a terminal closure receipt.
// Registry 保存有界、非持久的本地连接状态。共享时钟下限只覆盖已观察的采样，
// 重启后重置。时钟追平前，进程内的物理关闭通知可能保持待处理，独立验证的代次栅栏继续生效。
// 已发出的清理可以完成；时钟不确定不表示已物理关闭。
type Registry struct {
	admission    AccountBanAuthority
	admissionAge time.Duration
	authority    GenerationAuthority
	cfg          Config
	mu           sync.Mutex
	total        int
	inFlight     int
	clockFloor   time.Time
	leaseNow     func() time.Time
	users        map[Principal]*group
	rotation     list.List
	expiration   list.List
	sweeping     bool
	expiring     bool
}

// Registration is an opaque handle for one reservation, not an authorization or credential.
// Registration 是单个保留记录的不透明句柄，不代表授权或凭证。
type Registration struct {
	r *Registry
	e *entry
}

// New creates an empty registry with explicit caps; no implicit authority is selected.
// New 使用明确上限创建空注册表，不隐式选择任何权威来源。
func New(authority GenerationAuthority, cfg Config) (*Registry, error) {
	if authority == nil || cfg.Now == nil || cfg.GlobalLimit < 1 || cfg.GlobalLimit > maxGlobal ||
		cfg.PerUserLimit < 1 || cfg.PerUserLimit > min(cfg.GlobalLimit, maxPerActor) ||
		cfg.ConcurrentNotify < 1 || cfg.ConcurrentNotify > min(cfg.GlobalLimit, maxNotify) ||
		cfg.Timeout <= 0 || cfg.Timeout > maxTimeout || cfg.RetryDelay <= 0 || cfg.RetryDelay > maxRetry ||
		cfg.FreshnessLease != 0 && (cfg.FreshnessLease < 100*time.Millisecond || cfg.FreshnessLease > 10*time.Second) {
		return nil, ErrInvalid
	}
	return &Registry{authority: authority, cfg: cfg, leaseNow: time.Now, users: make(map[Principal]*group)}, nil
}

// Register reserves local capacity and rechecks durable authority before returning a handle.
// Register 保留本地容量，并在返回句柄前再次核验持久权威。
// The caller must already own authenticated identity and the physical connection.
// 调用方必须已持有经认证的身份及物理连接。
func (r *Registry) Register(ctx context.Context, p Principal, connectionID string, lifetime session.Session, notify Notify) (*Registration, error) {
	id, idErr := message.ParseID(connectionID)
	if r == nil || r.authority == nil || ctx == nil || p.User() == "" || p.Tenant().String() == "" ||
		notify == nil || idErr != nil || lifetime.Generation() == 0 || lifetime.ExpiresAt().IsZero() {
		return nil, ErrInvalid
	}
	op, cancel := context.WithTimeout(ctx, r.cfg.Timeout)
	defer cancel()
	first, err := r.readRegistration(op, p)
	before := first.generation
	if err != nil {
		return nil, err
	}
	e := &entry{principal: p, id: id, lifetime: lifetime, notify: notify, provisional: true}
	now := r.sampleTime(op)
	r.mu.Lock()
	timeOK := r.observeTimeLocked(now)
	g := r.users[p]
	var eligibility error
	if timeOK && op.Err() == nil {
		eligibility = r.registrationDecisionLocked(g, first, now, observedBanPolicy{})
	}
	switch {
	case op.Err() != nil:
		r.mu.Unlock()
		return nil, ErrUnavailable
	case !timeOK:
		if g != nil && r.admission == nil {
			r.observeLocked(g, before)
		}
		r.mu.Unlock()
		return nil, ErrUnavailable
	case eligibility != nil:
		if g != nil && eligibility == ErrInactive {
			r.observeLocked(g, before)
		}
		r.mu.Unlock()
		return nil, eligibility
	case lifetime.Check(now, before) != nil:
		if g != nil {
			r.observeLocked(g, before)
		}
		r.mu.Unlock()
		return nil, ErrInactive
	case g != nil && before < g.floor:
		r.mu.Unlock()
		return nil, ErrInactive
	case g != nil && g.items[id] != nil:
		r.observeLocked(g, before)
		r.mu.Unlock()
		return nil, ErrDuplicate
	case r.total >= r.cfg.GlobalLimit || (g != nil && len(g.items) >= r.cfg.PerUserLimit):
		if g != nil {
			r.observeLocked(g, before)
		}
		r.mu.Unlock()
		return nil, ErrCapacity
	}
	if g == nil {
		g = &group{floor: before, observedBan: first.policy.policyStamp(), items: make(map[message.ID]*entry)}
		g.rotation = r.rotation.PushBack(p)
		if r.cfg.FreshnessLease != 0 {
			g.expiration = r.expiration.PushBack(p)
		}
		r.users[p] = g
	} else {
		r.observeLocked(g, before)
	}
	g.items[id] = e
	r.total++
	r.mu.Unlock()

	started := r.leaseSample(op)
	last, readErr := r.readRegistration(op, p)
	after := last.generation
	finished := r.sampleTime(op)
	r.mu.Lock()
	defer r.mu.Unlock()
	// Record every acquired sample, even after a failed/canceled authority check.
	// 记录每次已获取的采样，包括权威检查失败或取消时。
	timeOK = r.observeTimeLocked(finished)
	if r.admission == nil && readErr == nil && op.Err() == nil {
		r.observeLocked(g, after)
	}
	if readErr != nil || op.Err() != nil || !timeOK {
		r.removeLocked(g, e)
		return nil, ErrUnavailable
	}
	decision := r.registrationDecisionLocked(g, last, finished, first.policy.policyStamp())
	if r.admission != nil && decision != ErrUnavailable {
		r.observeLocked(g, after)
	}
	if decision != nil {
		r.removeLocked(g, e)
		return nil, decision
	}
	if e.fenced || after < g.floor || lifetime.Check(finished, after) != nil {
		r.removeLocked(g, e)
		return nil, ErrInactive
	}
	if r.cfg.FreshnessLease != 0 {
		if !r.renewLocked(e, started, r.leaseNow()) {
			r.removeLocked(g, e)
			return nil, ErrUnavailable
		}
	}
	e.provisional = false
	return &Registration{r: r, e: e}, nil
}

func (r *Registry) readGeneration(ctx context.Context, p Principal) (session.Generation, error) {
	if ctx.Err() != nil {
		return 0, ErrUnavailable
	}
	gen, err := r.authority.CurrentGeneration(ctx, p)
	if err != nil || gen == 0 || ctx.Err() != nil {
		return 0, ErrUnavailable
	}
	return gen, nil
}

func (r *Registry) sampleTime(ctx context.Context) time.Time {
	if ctx.Err() != nil {
		return time.Time{}
	}
	return r.cfg.Now()
}

func (r *Registry) observeTimeLocked(now time.Time) bool {
	// Expiry uses UTC wall time, not the runtime's elapsed monotonic clock.
	// 到期判断使用 UTC 墙钟，而非运行时的单调累计时钟。
	now = now.UTC()
	if now.IsZero() || now.Before(r.clockFloor) {
		return false
	}
	r.clockFloor = now
	return true
}

func (r *Registry) observeLocked(g *group, gen session.Generation) {
	if gen <= g.floor {
		return
	}
	g.floor = gen
	for _, e := range g.items {
		if e.lifetime.Generation() < gen {
			e.fenced = true
		}
	}
}

func (r *Registry) removeLocked(g *group, e *entry) {
	if g.items[e.id] != e {
		return
	}
	delete(g.items, e.id)
	r.total--
	if len(g.items) == 0 {
		r.rotation.Remove(g.rotation)
		if g.expiration != nil {
			r.expiration.Remove(g.expiration)
		}
		delete(r.users, e.principal)
	}
}

// Validate checks current local and external generations for a registered connection.
// Validate 核验已注册连接的当前本地及外部代次。
// A successful result does not authorize a channel or close a publish-time revocation race.
// 成功结果不授予频道权限，也不封闭发布时的撤销竞态。
func (h *Registration) Validate(ctx context.Context) error {
	if h == nil || h.r == nil || h.e == nil || ctx == nil {
		return ErrInvalid
	}
	r, e := h.r, h.e
	if !h.LocallyFresh() {
		return ErrInactive
	}
	op, cancel := context.WithTimeout(ctx, r.cfg.Timeout)
	defer cancel()
	r.mu.Lock()
	g := r.users[e.principal]
	active := g != nil && g.items[e.id] == e && !e.provisional && !e.fenced && !e.released
	r.mu.Unlock()
	if !active {
		return ErrInactive
	}
	started := r.leaseSample(op)
	gen, err := r.readGeneration(op, e.principal)
	if err != nil {
		return err
	}
	now := r.sampleTime(op)
	r.mu.Lock()
	defer r.mu.Unlock()
	timeOK := r.observeTimeLocked(now)
	if op.Err() != nil {
		return ErrUnavailable
	}
	if g.items[e.id] != e || e.released {
		return ErrInactive
	}
	if gen < g.floor {
		return ErrUnavailable
	}
	r.observeLocked(g, gen)
	if !timeOK {
		return ErrUnavailable
	}
	if e.fenced || e.lifetime.Check(now, gen) != nil {
		e.fenced = true
		return ErrInactive
	}
	if r.cfg.FreshnessLease != 0 && !r.renewLocked(e, started, r.leaseNow()) {
		return ErrInactive
	}
	return nil
}

// Release records confirmed physical closure and is idempotent.
// Release 记录已确认的物理连接关闭，可重复调用。
// Capacity of an in-flight callback is retained until that call returns.
// 正在运行的回调会保留容量，直到调用返回。
func (h *Registration) Release() {
	if h == nil || h.r == nil || h.e == nil {
		return
	}
	r, e := h.r, h.e
	r.mu.Lock()
	defer r.mu.Unlock()
	if g := r.users[e.principal]; g != nil && g.items[e.id] == e {
		e.released = true
		if !e.notifying {
			r.removeLocked(g, e)
		}
	}
}

// Reconciliation accounts for notification attempts, not durable or physical closure.
// Reconciliation 记录通知尝试，不代表持久提交或物理关闭。
type Reconciliation struct {
	Notified int
	Failed   int
	Pending  int
}

// Reconcile observes authoritative generation and notifies only that principal's fenced connections.
// Reconcile 读取权威代次，仅通知该主体已被栅栏阻止的连接。
// It spends one shared time budget, uses no detached work, and leaves unconfirmed entries pending.
// 使用统一时限，不启动脱离管理的工作，并保留未确认的待处理记录。
func (r *Registry) Reconcile(ctx context.Context, p Principal) (Reconciliation, error) {
	return r.reconcile(ctx, p, 0)
}

// ReconcileAtLeast refuses to report local reconciliation until the reader sees the committed generation.
// ReconcileAtLeast 在读取方观察到已提交代次前拒绝报告本地协调结果。
func (r *Registry) ReconcileAtLeast(ctx context.Context, p Principal, committed session.Generation) (Reconciliation, error) {
	if committed == 0 {
		return Reconciliation{}, ErrInvalid
	}
	return r.reconcile(ctx, p, committed)
}

func (r *Registry) reconcile(ctx context.Context, p Principal, committed session.Generation) (Reconciliation, error) {
	if r == nil || r.authority == nil || ctx == nil || p.User() == "" || p.Tenant().String() == "" {
		return Reconciliation{}, ErrInvalid
	}
	op, cancel := context.WithTimeout(ctx, r.cfg.Timeout)
	defer cancel()
	started := r.leaseSample(op)
	gen, err := r.readGeneration(op, p)
	if err != nil {
		return Reconciliation{}, err
	}
	if gen < committed {
		return Reconciliation{}, ErrUnavailable
	}
	now := r.sampleTime(op)
	r.mu.Lock()
	g := r.users[p]
	timeOK := r.observeTimeLocked(now)
	if op.Err() != nil {
		r.mu.Unlock()
		return Reconciliation{}, ErrUnavailable
	}
	if g != nil {
		r.observeLocked(g, gen)
	}
	if !timeOK || (g != nil && gen < g.floor) {
		r.mu.Unlock()
		return Reconciliation{}, ErrUnavailable
	}
	if g == nil {
		r.mu.Unlock()
		return Reconciliation{}, nil
	}
	candidates := make([]*entry, 0, len(g.items))
	for _, e := range g.items {
		if !now.Before(e.lifetime.ExpiresAt()) {
			e.fenced = true
		}
		if !e.fenced && !e.provisional && !e.released && r.cfg.FreshnessLease != 0 {
			r.renewLocked(e, started, r.leaseNow())
		}
		if e.fenced && !e.provisional && !e.released {
			candidates = append(candidates, e)
		}
	}
	r.mu.Unlock()

	return r.notifyFenced(op, p, g, candidates, now)
}

func (r *Registry) notifyFenced(op context.Context, p Principal, g *group, candidates []*entry, now time.Time) (Reconciliation, error) {
	var result Reconciliation
	for _, e := range candidates {
		if op.Err() != nil {
			break
		}
		if !r.tryNotify(op, g, e, now) {
			continue
		}
		// A cooperative callback runs synchronously, with no registry lock held.
		// 协作式回调同步运行，不持有任何注册表锁。
		err := e.notify(op)
		r.finishNotify(g, e, now.Add(r.cfg.RetryDelay))
		if err != nil || op.Err() != nil {
			result.Failed++
		} else {
			result.Notified++
		}
	}
	r.mu.Lock()
	if current := r.users[p]; current != nil {
		for _, e := range current.items {
			if e.fenced && !e.released {
				result.Pending++
			}
		}
	}
	r.mu.Unlock()
	if op.Err() != nil || result.Failed != 0 {
		return result, ErrUnavailable
	}
	return result, nil
}

func (r *Registry) tryNotify(ctx context.Context, g *group, e *entry, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ctx.Err() != nil || r.inFlight >= r.cfg.ConcurrentNotify || r.users[e.principal] != g ||
		g.items[e.id] != e || e.notifying || e.released || now.Before(e.nextAttempt) {
		return false
	}
	e.notifying = true
	r.inFlight++
	return true
}

func (r *Registry) finishNotify(g *group, e *entry, retry time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e.notifying = false
	r.inFlight--
	e.nextAttempt = retry
	if e.released {
		r.removeLocked(g, e)
	}
}

// Stats exposes local bounded bookkeeping only; it does not prove authority or broker health.
// Stats 只公开本地有界记录状态，不代表权威来源或消息中间件健康。
type Stats struct {
	Occupancy int
	Reserved  int
	Fenced    int
	InFlight  int
}

// Stats returns aggregate counts without exposing tenants, subjects, or connections.
// Stats 返回聚合计数，不暴露租户、主体或连接。
func (r *Registry) Stats() Stats {
	if r == nil {
		return Stats{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	result := Stats{Occupancy: r.total, InFlight: r.inFlight}
	for _, g := range r.users {
		for _, e := range g.items {
			if e.provisional {
				result.Reserved++
			}
			if e.fenced {
				result.Fenced++
			}
		}
	}
	return result
}
