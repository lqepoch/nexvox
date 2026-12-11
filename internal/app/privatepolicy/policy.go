// Package privatepolicy combines authoritative private routing with moderation.
// Package privatepolicy 将权威私信路由与双边审核策略结合。
package privatepolicy

import (
	"context"
	"errors"
	"time"

	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

var (
	// ErrInvalid rejects an invalid actor, peer reference, or operation.
	// ErrInvalid 拒绝无效的主体、对方引用或请求操作。
	ErrInvalid = errors.New("invalid private policy request")
	// ErrUnavailable reports that current trusted policy or routing cannot be verified.
	// ErrUnavailable 表示无法核验当前可信策略或路由。
	ErrUnavailable = errors.New("private policy unavailable")
	// ErrDenied is a private operation not granted by policy.
	// ErrDenied 表示策略未授予该私信操作。
	ErrDenied = errors.New("private operation not permitted")
	// ErrConcealed hides inactive or blocked private scopes without describing why.
	// ErrConcealed 隐藏不可使用或被屏蔽的私信范围，不透露原因。
	ErrConcealed = errors.New("private scope not available")
	// ErrNoPeer is the directory's explicit absence result, not an outage.
	// ErrNoPeer 表示目录确认对方不存在，并不表示目录故障。
	ErrNoPeer = errors.New("no active private peer")
)

const (
	maxTimeout  = 3 * time.Second
	maxFactsAge = time.Minute
)

// PeerReference is a syntactically valid requested peer reference, not an identity or grant.
// PeerReference 是格式有效的对方引用，不代表身份或授权。
type PeerReference struct{ value message.ID }

// ParsePeerReference validates the local peer reference grammar without granting access.
// ParsePeerReference 校验本地对方引用格式，不授予任何权限。
func ParsePeerReference(raw string) (PeerReference, error) {
	id, err := message.ParseID(raw)
	if err != nil {
		return PeerReference{}, ErrInvalid
	}
	return PeerReference{value: id}, nil
}

// String returns the canonical peer lookup reference.
// String 返回规范对方查找引用。
func (r PeerReference) String() string { return r.value.String() }

// Lookup is scoped by the verified actor's tenant, never by request data.
// Lookup 以已验证主体的租户为范围，不由请求数据指定。
type Lookup struct {
	Tenant channel.TenantID
	Peer   PeerReference
}

// Freshness is an actual authority observation and its exclusive expiration.
// Freshness 是权威来源的实际观察时间及其排他到期时刻。
// A cache hit must not be relabeled as a fresh observation.
// 缓存命中不得重新标记为最新观察。
type Freshness struct {
	ObservedAt time.Time
	ValidUntil time.Time
}

// PeerBinding echoes the exact query and the verified canonical peer record.
// PeerBinding 回传确切查询与已核验的规范对方账户。
type PeerBinding struct {
	Lookup Lookup
	Peer   moderation.Principal
	Age    Freshness
}

// Directory resolves a canonical peer within an exact tenant. It must honor cancellation.
// Directory 在确切租户内解析规范对方账户，必须响应取消。
type Directory interface {
	LookupPrivatePeer(context.Context, Lookup) (PeerBinding, error)
}

// GrantRequest binds the fresh application authority to actor, direction, pair, and action.
// GrantRequest 将应用权威核验绑定到主体、方向、关系对及操作。
type GrantRequest struct {
	Actor  moderation.Principal
	Peer   moderation.Principal
	Pair   channel.PrivatePair
	Action moderation.PrivateAction
}

// Grant is the authority's explicit decision for this exact request.
// Grant 是权威来源针对该确切请求作出的明确决定。
type Grant struct {
	Request GrantRequest
	Allowed bool
	Age     Freshness
}

// Authority supplies current general permission independently from moderation.
// Authority 独立于审核状态提供当前一般权限。
// It must honor cancellation and must not substitute unavailable facts with grants.
// 实现必须响应取消，不得在权威状态不可用时替换为授权。
type Authority interface {
	AuthorizePrivate(context.Context, GrantRequest) (Grant, error)
}

// Config bounds lookup time and fact age, and supplies the trusted clock.
// Config 限制查询时长和事实年龄，并提供可信时钟。
type Config struct {
	Timeout     time.Duration
	MaxFactsAge time.Duration
	Now         func() time.Time
}

// Authorized is a point-in-time authorization for a future in-process operation.
// Authorized 表示对未来进程内操作作出的时点授权。
// It is not a durable acceptance, an audience, nor a revocation fence.
// 它不是持久接收凭证、传播受众或撤销栅栏。
type Authorized struct {
	request    GrantRequest
	validUntil time.Time
}

// Scope returns the authorized pair and its directional actor/action facts.
// Scope 返回已授权关系对及其主体方向和操作事实。
func (a Authorized) Scope() GrantRequest { return a.request }

// ValidUntil returns the exclusive upper bound from backing facts; it is not a cache grant.
// ValidUntil 返回依赖事实的排他时间上限；它不是缓存授权。
func (a Authorized) ValidUntil() time.Time { return a.validUntil }

// Coordinator derives private scopes and checks general policy and moderation on every request.
// Coordinator 为每次请求推导私信作用域，并核验一般权限及双边审核状态。
type Coordinator struct {
	directory  Directory
	authority  Authority
	moderation *moderation.Service
	cfg        Config
}

// New requires all authorities and explicit finite budgets.
// New 要求提供所有权威来源及明确的有限预算。
func New(directory Directory, authority Authority, overlay *moderation.Service, cfg Config) (*Coordinator, error) {
	if directory == nil || authority == nil || overlay == nil || cfg.Now == nil ||
		cfg.Timeout <= 0 || cfg.Timeout > maxTimeout || cfg.MaxFactsAge <= 0 || cfg.MaxFactsAge > maxFactsAge {
		return nil, ErrInvalid
	}
	return &Coordinator{directory: directory, authority: authority, moderation: overlay, cfg: cfg}, nil
}

// Check derives the tenant and local actor from trusted authentication, never a supplied token or route.
// Check 从可信认证推导租户和本地主体，绝不使用传入的令牌或路由。
// A moderation permit alone cannot grant either send or history access.
// 单独的审核允许结果不能授予发送或历史访问权限。
func (c *Coordinator) Check(ctx context.Context, actor send.VerifiedActor, reference PeerReference, action moderation.PrivateAction) (Authorized, error) {
	if ctx == nil || actor.Tenant.String() == "" || reference.String() == "" || (action != moderation.Send && action != moderation.History) {
		return Authorized{}, ErrInvalid
	}
	subject, err := moderation.ParseSubjectID(actor.Subject)
	if err != nil {
		return Authorized{}, ErrInvalid
	}
	if c == nil || c.cfg.Now == nil {
		return Authorized{}, ErrUnavailable
	}
	op, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	started := c.cfg.Now()
	if op.Err() != nil || started.IsZero() {
		return Authorized{}, ErrUnavailable
	}
	query := Lookup{Tenant: actor.Tenant, Peer: reference}
	binding, err := c.directory.LookupPrivatePeer(op, query)
	if op.Err() != nil {
		return Authorized{}, ErrUnavailable
	}
	if errors.Is(err, ErrNoPeer) {
		return Authorized{}, ErrConcealed
	}
	if err != nil || binding.Lookup != query || binding.Peer.Tenant.String() == "" || binding.Peer.Subject.String() == "" {
		return Authorized{}, ErrUnavailable
	}
	now := c.cfg.Now()
	directoryUntil, ok := c.validUntil(binding.Age, now)
	if !ok || now.Before(started) {
		return Authorized{}, ErrUnavailable
	}
	if binding.Peer.Tenant != actor.Tenant || binding.Peer.Subject == subject {
		return Authorized{}, ErrConcealed
	}

	local := moderation.Principal{Tenant: actor.Tenant, Subject: subject}
	pair, err := derivePair(local, binding.Peer)
	if err != nil {
		return Authorized{}, ErrUnavailable
	}
	request := GrantRequest{Actor: local, Peer: binding.Peer, Pair: pair, Action: action}
	grant, err := c.authority.AuthorizePrivate(op, request)
	if err != nil || op.Err() != nil || grant.Request != request {
		return Authorized{}, ErrUnavailable
	}
	checked := c.cfg.Now()
	grantUntil, ok := c.validUntil(grant.Age, checked)
	if !ok || checked.Before(now) || !checked.Before(directoryUntil) {
		return Authorized{}, ErrUnavailable
	}
	if !grant.Allowed {
		return Authorized{}, ErrDenied
	}

	decision, err := c.moderation.CheckPrivate(op, request.Actor, request.Peer, action)
	finished := c.cfg.Now()
	until := directoryUntil
	if grantUntil.Before(until) {
		until = grantUntil
	}
	if err != nil || op.Err() != nil || finished.Before(checked) || !finished.Before(until) {
		return Authorized{}, ErrUnavailable
	}
	switch decision {
	case moderation.Conceal:
		return Authorized{}, ErrConcealed
	case moderation.Permit:
		return Authorized{request: request, validUntil: until.UTC()}, nil
	default:
		return Authorized{}, ErrDenied
	}
}

func (c *Coordinator) validUntil(age Freshness, now time.Time) (time.Time, bool) {
	if now.IsZero() || age.ObservedAt.IsZero() || age.ValidUntil.IsZero() || now.Before(age.ObservedAt) {
		return time.Time{}, false
	}
	until := age.ValidUntil
	if max := age.ObservedAt.Add(c.cfg.MaxFactsAge); max.Before(until) {
		until = max
	}
	return until, now.Before(until)
}

func derivePair(actor, peer moderation.Principal) (channel.PrivatePair, error) {
	a, err := channel.NewPrivateParticipant(actor.Tenant, actor.Subject.String())
	if err != nil {
		return channel.PrivatePair{}, err
	}
	b, err := channel.NewPrivateParticipant(peer.Tenant, peer.Subject.String())
	if err != nil {
		return channel.PrivatePair{}, err
	}
	return channel.NewPrivatePair(a, b)
}
