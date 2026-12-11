package authorization

import (
	"context"
	"errors"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// AdmissionActor is an authenticated canonical account identity, never client input.
// AdmissionActor 是已认证的规范账户身份，不能来自客户端输入。
type AdmissionActor struct {
	Tenant  channel.TenantID
	Account string
}

// AdmissionKind explicitly identifies the authority-owned route classification.
// AdmissionKind 显式标识由权威方持有的路由分类。
type AdmissionKind uint8

const (
	// AdmissionLegacy marks a known non-guild route, not an absent classification.
	// AdmissionLegacy 标识已知的非公会路由，不表示缺失分类。
	AdmissionLegacy AdmissionKind = iota + 1
	// AdmissionGuild marks an explicitly provisioned guild route.
	// AdmissionGuild 标识显式配置的公会路由。
	AdmissionGuild
)

// AdmissionSnapshot is one exact account-to-player and route authority observation.
// AdmissionSnapshot 是一次确切的账户到玩家绑定及路由权威读取。
// Member only applies to legacy routes. Guild fields do not replace action grants.
// Member 仅用于旧版路由。公会字段不能代替操作授权。
type AdmissionSnapshot struct {
	Actor              AdmissionActor
	Player             channel.GuildPlayerID
	PlayerWorld        channel.WorldID
	Route              channel.WorldChannelKey
	Kind               AdmissionKind
	DefinitionRevision uint64
	Policy             Policy
	Member             bool
	Guild              channel.GuildDefinition
	MembershipRevision uint64
	Membership         channel.GuildMembership
}

// VersionedAuthority obtains coherent current facts from the owning authority in one call.
// VersionedAuthority 一次调用从拥有者处获取一致且最新的事实。
// Return ErrDenied for an absent, foreign or inaccessible binding; return an error
// for uncertainty. Do not restamp cached observations or mutate policy slices.
// 绑定缺失、跨租户或不可访问时返回 ErrDenied；状态不明确时返回错误。
// 不得给缓存读取重新标记版本，也不得修改策略切片。
type VersionedAuthority interface {
	ResolveAdmission(context.Context, AdmissionActor, channel.WorldChannelKey) (AdmissionSnapshot, error)
}

// AdmissionGate checks opt-in fresh admission; it does not revoke active access.
// AdmissionGate 检查选择启用的新访问准入；不会撤销已有访问。
type AdmissionGate struct {
	source  VersionedAuthority
	timeout time.Duration
}

// NewAdmissionGate requires explicit authority and a positive lookup budget.
// NewAdmissionGate 要求显式的权威方和正数查询预算。
func NewAdmissionGate(source VersionedAuthority, timeout time.Duration) (AdmissionGate, error) {
	if source == nil || timeout <= 0 {
		return AdmissionGate{}, ErrUnavailable
	}
	return AdmissionGate{source, timeout}, nil
}

// Check admits only a fresh subscribe, publish or history request.
// Check 仅检查新订阅、发布或历史请求的准入。
func (g AdmissionGate) Check(ctx context.Context, actor AdmissionActor, route channel.WorldChannelKey, action Action) error {
	switch action {
	case Subscribe:
		return g.check(ctx, actor, route, Subscribe, channel.GuildSubscribe)
	case Publish:
		return g.check(ctx, actor, route, Publish, channel.GuildPublish)
	case History:
		return g.check(ctx, actor, route, History, channel.GuildHistory)
	default:
		return ErrDenied
	}
}

// CheckRecovery requires the underlying subscription grant, not a new grant bit.
// CheckRecovery 要求底层订阅授权，不新增授权位。
func (g AdmissionGate) CheckRecovery(ctx context.Context, actor AdmissionActor, route channel.WorldChannelKey) error {
	return g.check(ctx, actor, route, Subscribe, channel.GuildRecover)
}

func (g AdmissionGate) check(ctx context.Context, actor AdmissionActor, route channel.WorldChannelKey, action Action, guildAccess channel.GuildAccess) error {
	if !route.Valid() || actor.Tenant != route.Tenant() || actor.Account == "" {
		return ErrDenied
	}
	if g.source == nil || ctx == nil {
		return ErrUnavailable
	}
	op, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	deadline, _ := op.Deadline()
	if op.Err() != nil || !time.Now().Before(deadline) {
		return ErrUnavailable
	}
	facts, err := g.source.ResolveAdmission(op, actor, route)
	if op.Err() != nil || !time.Now().Before(deadline) {
		return ErrUnavailable
	}
	if err != nil {
		if errors.Is(err, ErrDenied) {
			return ErrDenied
		}
		return ErrUnavailable
	}
	if facts.Actor != actor || facts.Player == (channel.GuildPlayerID{}) ||
		facts.PlayerWorld != route.World() || facts.Route != route || facts.DefinitionRevision == 0 {
		return ErrDenied
	}
	switch facts.Kind {
	case AdmissionLegacy:
		if facts.Guild != (channel.GuildDefinition{}) || facts.MembershipRevision != 0 || facts.Membership != (channel.GuildMembership{}) {
			return ErrDenied
		}
		return checkPolicy(facts.Policy, facts.Member, action)
	case AdmissionGuild:
		if facts.Membership.DefinitionRevision != facts.DefinitionRevision ||
			!facts.Guild.MembershipEligible(route, facts.Player, guildAccess, facts.MembershipRevision, facts.Membership) {
			return ErrDenied
		}
		return checkPolicy(facts.Policy, true, action)
	default:
		return ErrDenied
	}
}
