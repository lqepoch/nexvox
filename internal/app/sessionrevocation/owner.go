// Package sessionrevocation orders an authoritative session fence before local notifications.
// Package sessionrevocation 在本地通知之前提交权威会话栅栏。
package sessionrevocation

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/domain/session"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

var (
	// ErrInvalid rejects invalid configuration, scope, or expected generation.
	// ErrInvalid 拒绝无效配置、作用域或预期代次。
	ErrInvalid = errors.New("invalid session revocation request")
	// ErrExpectedAhead means the expected generation does not yet exist.
	// ErrExpectedAhead 表示预期代次尚不存在。
	ErrExpectedAhead = errors.New("expected session generation ahead of authority")
	// ErrExhausted means the current generation cannot advance without wrapping.
	// ErrExhausted 表示当前代次无法递增而不回绕。
	ErrExhausted = errors.New("session generation exhausted")
	// ErrUnconfirmed means there is no authoritative evidence of the requested fence.
	// ErrUnconfirmed 表示没有证实请求栅栏的权威证据。
	ErrUnconfirmed = errors.New("session revocation generation unconfirmed")
	// ErrLocalPending means generation was confirmed but local closure is not confirmed by this call.
	// ErrLocalPending 表示代次已确认，但此次调用未确认本地连接关闭。
	ErrLocalPending = errors.New("session generation fenced; local reconciliation incomplete")
)

const maxPhaseTimeout = 3 * time.Second

// Authority atomically compares and advances one tenant/account generation.
// Authority 原子比较并推进一个租户账户的代次。
// It must honor context and return nil only for a confirmed committed advance by exactly one.
// 实现必须响应上下文，且仅在确认已提交单次递增时返回 nil。
type Authority interface {
	sessionregistry.GenerationAuthority
	CompareAndAdvance(context.Context, sessionregistry.Principal, session.Generation) (session.Generation, error)
}

// Config gives each synchronous phase its own finite budget under the caller's context.
// Config 在调用方上下文之下为各同步阶段提供独立的有限时限。
type Config struct {
	AuthorityTimeout time.Duration
	ReconcileTimeout time.Duration
	Registry         sessionregistry.Config
	// Diagnostics is an optional borrowed application pump.
	// Diagnostics 是由应用注入的可选诊断队列。
	Diagnostics *logging.Pump
}

// Evidence distinguishes our confirmed CAS from observing an already newer generation.
// Evidence 区分本次已确认 CAS 与观察到的已较新代次。
type Evidence uint8

const (
	// NoEvidence means a retry with the same expected value is necessary.
	// NoEvidence 表示应使用相同预期值重试。
	NoEvidence Evidence = iota
	// AdvancedByThisCall means the authority confirmed exactly one new generation from our CAS.
	// AdvancedByThisCall 表示权威来源确认本次 CAS 确实推进了一个代次。
	AdvancedByThisCall
	// ObservedNewer means a newer generation is confirmed without attributing who advanced it.
	// ObservedNewer 表示已确认存在较新代次，不推断由谁推进。
	ObservedNewer
)

// LocalStatus is a registry observation, never a cluster-wide closure report.
// LocalStatus 是注册表观察结果，绝非整个集群的连接关闭报告。
type LocalStatus uint8

const (
	// LocalNotAttempted means no notification pass was started.
	// LocalNotAttempted 表示尚未启动通知流程。
	LocalNotAttempted LocalStatus = iota
	// LocalUnconfirmed means reconciliation did not finish a trustworthy observation.
	// LocalUnconfirmed 表示协调过程未完成可信观察。
	LocalUnconfirmed
	// LocalPending means registered fenced sockets still await confirmed physical release.
	// LocalPending 表示已登记的被栅栏连接仍等待确认物理释放。
	LocalPending
	// LocalNoPending means no pending fenced registration was observed at the end of this pass.
	// LocalNoPending 表示本次流程结束时未观察到待处理的已栅栏登记。
	LocalNoPending
)

// Result separates authoritative generation evidence from local notification and closure tracking.
// Result 将权威代次证据与本地通知、关闭跟踪分离。
type Result struct {
	Generation session.Generation
	Evidence   Evidence
	Local      LocalStatus
	Details    sessionregistry.Reconciliation
}

// Owner holds scoped write authority and a local registry for the same durable generation state.
// Owner 持有限定的写入权威及对应同一持久化代次状态的本地注册表。
type Owner struct {
	authority Authority
	registry  *sessionregistry.Registry
	cfg       Config
}

// New creates an owner and an empty bounded registry on the supplied trusted authority.
// New 在给定可信权威来源上创建管理者及空的有界注册表。
func New(authority Authority, cfg Config) (*Owner, error) {
	return NewWithGenerationReader(authority, authority, cfg)
}

// NewWithGenerationReader separates registration reads from scoped revocation writes.
// The caller must bind both to the same underlying durable generation state.
// NewWithGenerationReader 将登记读取与限定的撤销写入分开。
// 调用方必须将两者绑定到同一个底层持久化代次状态。
func NewWithGenerationReader(authority Authority, reader sessionregistry.GenerationAuthority, cfg Config) (*Owner, error) {
	if authority == nil || reader == nil || cfg.AuthorityTimeout <= 0 || cfg.AuthorityTimeout > maxPhaseTimeout ||
		cfg.ReconcileTimeout <= 0 || cfg.ReconcileTimeout > maxPhaseTimeout {
		return nil, ErrInvalid
	}
	registry, err := sessionregistry.New(reader, cfg.Registry)
	if err != nil {
		return nil, ErrInvalid
	}
	return &Owner{authority: authority, registry: registry, cfg: cfg}, nil
}

// Registry returns the owner-bound registry for trusted local connection registration.
// Registry 返回绑定管理者的注册表，供可信本地连接登记使用。
func (o *Owner) Registry() *sessionregistry.Registry {
	if o == nil {
		return nil
	}
	return o.registry
}

// Revoke ensures generations at or below expected are fenced before local reconciliation.
// Revoke 在本地协调之前确认预期代次及更早代次已被栅栏阻止。
// The privileged caller must authorize this exact tenant/account and reuse expected on retries.
// 特权调用方必须授权确切租户账户，并在重试时使用同一个预期值。
func (o *Owner) Revoke(ctx context.Context, principal sessionregistry.Principal, expected session.Generation) (Result, error) {
	result, err := o.revoke(ctx, principal, expected)
	// A normal return with our proven CAS justifies this coarse state signal,
	// even when local reconciliation is pending. It records no closure result.
	// 正常返回且确证本次 CAS 后才发送粗粒度状态事件，即使本地协调仍待完成；不记录关闭结果。
	if result.Evidence == AdvancedByThisCall {
		o.cfg.Diagnostics.TryLog(logging.Event{Module: logging.Session, Code: logging.StateTransition})
	}
	return result, err
}

func (o *Owner) revoke(ctx context.Context, principal sessionregistry.Principal, expected session.Generation) (Result, error) {
	if o == nil || o.registry == nil || ctx == nil || expected == 0 || principal.Tenant().String() == "" || principal.User() == "" {
		return Result{}, ErrInvalid
	}
	authorityCtx, cancel := context.WithTimeout(ctx, o.cfg.AuthorityTimeout)
	result, err := o.fence(authorityCtx, principal, expected)
	cancel()
	if err != nil {
		return Result{}, err
	}

	if ctx.Err() != nil {
		return result, ErrLocalPending
	}
	localCtx, stop := context.WithTimeout(ctx, o.cfg.ReconcileTimeout)
	defer stop()
	details, err := o.registry.ReconcileAtLeast(localCtx, principal, result.Generation)
	result.Details = details
	if err != nil || localCtx.Err() != nil {
		result.Local = LocalUnconfirmed
		return result, ErrLocalPending
	}
	if details.Pending != 0 {
		result.Local = LocalPending
		return result, ErrLocalPending
	}
	result.Local = LocalNoPending
	return result, nil
}

func (o *Owner) fence(ctx context.Context, p sessionregistry.Principal, expected session.Generation) (Result, error) {
	current, err := o.read(ctx, p)
	if err != nil {
		return Result{}, err
	}
	switch {
	case current > expected:
		return Result{Generation: current, Evidence: ObservedNewer}, nil
	case current < expected:
		return Result{}, ErrExpectedAhead
	case current == math.MaxUint64:
		return Result{}, ErrExhausted
	case ctx.Err() != nil:
		return Result{}, ErrUnconfirmed
	}

	next, advanceErr := o.authority.CompareAndAdvance(ctx, p, expected)
	if advanceErr == nil && next == expected+1 {
		// A confirmed CAS remains evidence even when the caller has just canceled.
		// 即使调用方刚刚取消，已确认的 CAS 仍是有效证据。
		return Result{Generation: next, Evidence: AdvancedByThisCall}, nil
	}

	// Never attribute a concurrent or ambiguous commit. Only a fresh read resolves the fence.
	// 不推断并发或不明确的提交归属，只通过最新读取确认栅栏。
	current, err = o.read(ctx, p)
	if err == nil && current > expected {
		return Result{Generation: current, Evidence: ObservedNewer}, nil
	}
	return Result{}, ErrUnconfirmed
}

func (o *Owner) read(ctx context.Context, p sessionregistry.Principal) (session.Generation, error) {
	if ctx.Err() != nil {
		return 0, ErrUnconfirmed
	}
	current, err := o.authority.CurrentGeneration(ctx, p)
	if err != nil || current == 0 || ctx.Err() != nil {
		return 0, ErrUnconfirmed
	}
	return current, nil
}
