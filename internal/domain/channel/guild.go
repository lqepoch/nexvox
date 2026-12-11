package channel

// GuildDefinition binds a dedicated guild-channel kind to an exact world route.
// GuildDefinition 将专用公会频道类型绑定到确切的世界路由。
// Its owner must provision it explicitly; the channel ID text has no meaning.
// 定义拥有者必须显式配置；频道 ID 的文本不表示类型。
type GuildDefinition struct {
	route    WorldChannelKey
	revision uint64
}

// NewGuildDefinition validates an explicit authority-owned binding, not a grant.
// NewGuildDefinition 校验权威方的显式绑定，不授予权限。
// The owner must not retype or reuse an existing route for another definition.
// 拥有者不能重新定义现有路由的类型或将其用于其他定义。
func NewGuildDefinition(route WorldChannelKey, revision uint64) (GuildDefinition, bool) {
	if !route.Valid() || revision == 0 {
		return GuildDefinition{}, false
	}
	return GuildDefinition{route: route, revision: revision}, true
}

// GuildPlayerID identifies a player for guild membership, never a display name.
// GuildPlayerID 标识公会成员关系中的玩家，不是显示名称。
type GuildPlayerID struct{ value string }

// ParseGuildPlayerID validates the opaque player ID syntax, not identity.
// ParseGuildPlayerID 仅校验不透明玩家 ID 的语法，不验证身份。
func ParseGuildPlayerID(raw string) (GuildPlayerID, error) {
	if err := validateComponent("guild player", raw); err != nil {
		return GuildPlayerID{}, err
	}
	return GuildPlayerID{value: raw}, nil
}

// GuildAccess identifies a supported fresh guild access decision.
// GuildAccess 标识受支持的公会频道新访问判定。
type GuildAccess uint8

const (
	// GuildSubscribe requires current membership for a fresh subscription.
	// GuildSubscribe 要求新订阅对应当前成员资格。
	GuildSubscribe GuildAccess = iota + 1
	// GuildPublish requires current membership before granting publish.
	// GuildPublish 要求发布前具备当前成员资格。
	GuildPublish
	// GuildHistory requires current membership before granting history.
	// GuildHistory 要求查询历史前具备当前成员资格。
	GuildHistory
	// GuildRecover requires current membership before fresh recovery admission.
	// GuildRecover 要求新的恢复准入具备当前成员资格。
	GuildRecover
)

// GuildMembership holds current exact-player evidence supplied only by authority.
// GuildMembership 保存仅由权威方提供的确切玩家当前成员证据。
type GuildMembership struct {
	Route              WorldChannelKey
	Player             GuildPlayerID
	DefinitionRevision uint64
	MembershipRevision uint64
	Present            bool
}

// MembershipEligible checks only the membership prerequisite, never grants access.
// MembershipEligible 仅检查成员资格前提，不授予访问权限。
// The authenticated player must already be bound to the route tenant/world. Load
// the definition, evidence, and current membership fence coherently from authority.
// 已认证玩家须已绑定到路由的租户和世界。须从权威方一致地读取定义、证据与当前成员栅栏。
// The fence is for this route's membership snapshot, not an individual joined-at
// revision. A stale self-consistent read is not detected, and active access is not revoked.
// 栅栏版本对应路由成员快照，不是个体加入版本。本方法无法识别内部一致的陈旧读取，也不撤销已有访问。
func (d GuildDefinition) MembershipEligible(route WorldChannelKey, player GuildPlayerID, access GuildAccess, currentRevision uint64, evidence GuildMembership) bool {
	switch access {
	case GuildSubscribe, GuildPublish, GuildHistory, GuildRecover:
	default:
		return false
	}
	return d.route.Valid() && d.revision > 0 && route == d.route &&
		player.value != "" && evidence.Route == route && evidence.Player == player &&
		evidence.DefinitionRevision == d.revision && currentRevision > 0 &&
		evidence.MembershipRevision == currentRevision && evidence.Present
}
