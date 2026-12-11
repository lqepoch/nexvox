package sessionregistry

import (
	"context"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/session"
)

// AccountBan identifies an explicit tenant-account admission rule.
// AccountBan 标识明确的租户账户准入规则。
type AccountBan = session.AccountBan

const (
	// AccountAllowed is an explicit absence of a current ban.
	// AccountAllowed 明确表示没有当前封禁。
	AccountAllowed = session.BanAbsent
	// AccountBannedUntil denies admission strictly before the supplied expiry.
	// AccountBannedUntil 在给定到期时刻之前拒绝准入。
	AccountBannedUntil = session.BanTimed
	// AccountBannedIndefinitely denies admission until authoritative lifting.
	// AccountBannedIndefinitely 在权威解除前拒绝准入。
	AccountBannedIndefinitely = session.BanIndefinite
)

// AccountAdmission is one coherent authority observation for an exact account.
// BanRevision is independent of session generation, never zero or reused.
// AccountAdmission 是确切账户的一次一致权限观测；封禁版本独立于会话代次，不得为零或重用。
type AccountAdmission struct {
	Principal   Principal
	Generation  session.Generation
	BanRevision uint64
	Ban         AccountBan
	ExpiresAt   time.Time
	ObservedAt  time.Time
}

// AccountBanAuthority returns both facts from the same current authority read.
// Each call must be a strongly coherent current read of trusted account state.
// Never cache or restamp its original observation. Age bounds are only an
// additional fail-closed check, not a substitute for current authority.
// AccountBanAuthority 每次必须从可信账户状态强一致地读取两个当前事实，不缓存或重写观测时刻。
// 时效上限只是附加校验，不能替代当前权威。必须响应取消，缺失状态不得解释为允许。
type AccountBanAuthority interface {
	GenerationAuthority
	CurrentAdmission(context.Context, Principal) (AccountAdmission, error)
}

// NewWithAccountBans enables scoped ban rechecks only for registration. It
// preserves independent session generation checks and opens no transport.
// NewWithAccountBans 仅为注册启用账户封禁复核，保留独立代次校验，不打开传输。
func NewWithAccountBans(authority AccountBanAuthority, cfg Config, maxAge time.Duration) (*Registry, error) {
	if authority == nil || maxAge <= 0 || maxAge > maxTimeout {
		return nil, ErrInvalid
	}
	r, err := New(authority, cfg)
	if err != nil {
		return nil, err
	}
	r.admission = authority
	r.admissionAge = maxAge
	return r, nil
}

type observedBanPolicy struct {
	revision uint64
	kind     AccountBan
	expiry   time.Time
}

func (a AccountAdmission) policyStamp() observedBanPolicy {
	return observedBanPolicy{a.BanRevision, a.Ban, a.ExpiresAt.UTC()}
}

func (p observedBanPolicy) follows(previous observedBanPolicy) bool {
	return p.revision > previous.revision ||
		(p.revision == previous.revision && p.kind == previous.kind && p.expiry.Equal(previous.expiry))
}

type registrationFacts struct {
	generation session.Generation
	policy     AccountAdmission
}

func (r *Registry) readRegistration(ctx context.Context, p Principal) (registrationFacts, error) {
	if r.admission == nil {
		gen, err := r.readGeneration(ctx, p)
		return registrationFacts{generation: gen}, err
	}
	if ctx.Err() != nil {
		return registrationFacts{}, ErrUnavailable
	}
	a, err := r.admission.CurrentAdmission(ctx, p)
	if ctx.Err() != nil || err != nil || a.Principal != p || a.Generation == 0 || a.BanRevision == 0 ||
		a.ObservedAt.IsZero() || a.Ban < AccountAllowed || a.Ban > AccountBannedIndefinitely ||
		(a.Ban == AccountBannedUntil && a.ExpiresAt.IsZero()) ||
		(a.Ban != AccountBannedUntil && !a.ExpiresAt.IsZero()) {
		return registrationFacts{}, ErrUnavailable
	}
	return registrationFacts{generation: a.Generation, policy: a}, nil
}

func (r *Registry) registrationDecisionLocked(g *group, f registrationFacts, now time.Time, prior observedBanPolicy) error {
	a := f.policy
	if r.admission == nil {
		return nil
	}
	// Compare wall-clock samples explicitly; bans expire by accrued time, never
	// by asynchronous deletion. Out-of-order authority observations fail closed.
	// 明确比较墙钟采样；封禁根据时刻到期，不依赖异步删除。乱序权威观测默认拒绝。
	wall, observed := now.UTC(), a.ObservedAt.UTC()
	stamp := a.policyStamp()
	if wall.Before(observed) || wall.Sub(observed) >= r.admissionAge || !stamp.follows(prior) ||
		(g != nil && (f.generation < g.floor || !stamp.follows(g.observedBan))) {
		return ErrUnavailable
	}
	// This local floor exists only while the group is present. It is neither
	// durable state nor a replacement for the source's exact current snapshot.
	// 此本地下限仅在组存在时保留，不是持久状态，也不能取代权威方当前确切快照。
	if g != nil && stamp.revision > g.observedBan.revision {
		g.observedBan = stamp
	}
	if a.Ban == AccountBannedIndefinitely || (a.Ban == AccountBannedUntil && wall.Before(a.ExpiresAt.UTC())) {
		return ErrInactive
	}
	return nil
}

// AccountBanSource provides a coherent typed account observation from the same
// underlying owner as CurrentGeneration, without depending on this package.
// AccountBanSource 提供与 CurrentGeneration 同一权威来源的一致类型化账户观测，
// 不依赖本包。
type AccountBanSource interface {
	GenerationAuthority
	CurrentAccountBan(context.Context, Principal) (session.AccountBanObservation, error)
}

type accountBanBridge struct{ AccountBanSource }

func (b accountBanBridge) CurrentAdmission(ctx context.Context, p Principal) (AccountAdmission, error) {
	v, err := b.CurrentAccountBan(ctx, p)
	if err != nil {
		return AccountAdmission{}, err
	}
	return AccountAdmission{Principal: Principal{tenant: v.Tenant, user: v.Subject}, Generation: v.Generation, BanRevision: v.Revision,
		Ban: v.Rule, ExpiresAt: v.ExpiresAt, ObservedAt: v.ObservedAt}, nil
}

// NewWithAccountBanSource adapts a neutral trusted observation into the
// dormant registration gate without opening any endpoints.
// NewWithAccountBanSource 将中立可信观测适配到未挂载的注册关口，不打开端点。
func NewWithAccountBanSource(source AccountBanSource, cfg Config, maxAge time.Duration) (*Registry, error) {
	if source == nil {
		return nil, ErrInvalid
	}
	return NewWithAccountBans(accountBanBridge{source}, cfg, maxAge)
}
