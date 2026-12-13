package channel

// ChannelKind is an explicit product kind, not a topic prefix or a grant.
// ChannelKind 是显式产品类型，不是主题前缀或授权。
type ChannelKind uint8

// Keep these IDs stable: typed group authority persists them under a versioned schema.
// 保持这些编号稳定：类型化组频道权威在版本化结构中持久保存它们。
const (
	KindWorld     ChannelKind = 1
	KindTrade     ChannelKind = 2
	KindAlliance  ChannelKind = 3
	KindGuild     ChannelKind = 4
	KindParty     ChannelKind = 5
	KindRaid      ChannelKind = 6
	KindMap       ChannelKind = 7
	KindProximity ChannelKind = 8
	KindSystem    ChannelKind = 9
)

func (k ChannelKind) Valid() bool {
	return k == KindWorld || k == KindTrade || k == KindAlliance || k == KindGuild || k == KindParty || k == KindRaid || k == KindMap || k == KindProximity || k == KindSystem
}

// ChannelScope binds a channel to the exact tenant and logical world.
// ChannelScope 将频道绑定到确切的租户和逻辑世界。
type ChannelScope struct {
	tenant TenantID
	world  WorldID
}

// NewWorldScope rejects uninitialized IDs; it does not authorize world access.
// NewWorldScope 拒绝未初始化的标识，但不授予世界访问权限。
func NewWorldScope(tenant TenantID, world WorldID) (ChannelScope, bool) {
	if tenant == (TenantID{}) || world == (WorldID{}) {
		return ChannelScope{}, false
	}
	return ChannelScope{tenant: tenant, world: world}, true
}

func (s ChannelScope) Valid() bool      { return s.tenant != (TenantID{}) && s.world != (WorldID{}) }
func (s ChannelScope) Tenant() TenantID { return s.tenant }
func (s ChannelScope) World() WorldID   { return s.world }

// RoutingKey is a comparable logical key; transport encoding belongs to the adapter.
// RoutingKey 是可比较的逻辑键；传输编码由适配器负责。
// The same alias in two kinds has different keys. This type has no legacy projection.
// 两种类型中的同一别名具有不同的键。本类型不提供旧格式投影。
type RoutingKey struct {
	kind  ChannelKind
	scope ChannelScope
	id    ChannelID
}

func NewRoutingKey(kind ChannelKind, scope ChannelScope, id ChannelID) (RoutingKey, bool) {
	if !kind.Valid() || !scope.Valid() || id == (ChannelID{}) {
		return RoutingKey{}, false
	}
	return RoutingKey{kind: kind, scope: scope, id: id}, true
}

// ParseWorldRoutingKey validates exact opaque identity components for an explicit kind.
// It does not decode a transport path, normalize identifiers, or authorize a route.
// ParseWorldRoutingKey 按显式频道类型校验原样标识；不解码传输路径、不规范化标识、不授予权限。
func ParseWorldRoutingKey(kind ChannelKind, tenant, world, id string) (RoutingKey, error) {
	t, err := ParseTenantID(tenant)
	if err != nil {
		return RoutingKey{}, err
	}
	w, err := ParseWorldID(world)
	if err != nil {
		return RoutingKey{}, err
	}
	c, err := ParseChannelID(id)
	if err != nil {
		return RoutingKey{}, err
	}
	scope, ok := NewWorldScope(t, w)
	if !ok {
		return RoutingKey{}, ErrInvalidID
	}
	key, ok := NewRoutingKey(kind, scope, c)
	if !ok {
		return RoutingKey{}, ErrInvalidID
	}
	return key, nil
}

func (k RoutingKey) Valid() bool         { return k.kind.Valid() && k.scope.Valid() && k.id != (ChannelID{}) }
func (k RoutingKey) Kind() ChannelKind   { return k.kind }
func (k RoutingKey) Scope() ChannelScope { return k.scope }
func (k RoutingKey) ID() ChannelID       { return k.id }

// ChannelLifecycle records authority-owned lifecycle, independent of permission.
// ChannelLifecycle 记录权威方持有的生命周期状态，与权限无关。
type ChannelLifecycle uint8

const (
	ChannelActive ChannelLifecycle = iota + 1
	ChannelArchived
)

// ChannelDefinition records one exact route and definition revision. Constructing
// it does not establish provenance, freshness, or an affirmative grant.
// ChannelDefinition 记录确切路由及定义版本；构造此值不能证明来源、时效或明确授权。
type ChannelDefinition struct {
	key       RoutingKey
	revision  uint64
	lifecycle ChannelLifecycle
}

func NewChannelDefinition(key RoutingKey, revision uint64, state ChannelLifecycle) (ChannelDefinition, bool) {
	if !key.Valid() || revision == 0 || (state != ChannelActive && state != ChannelArchived) {
		return ChannelDefinition{}, false
	}
	return ChannelDefinition{key: key, revision: revision, lifecycle: state}, true
}

func (d ChannelDefinition) Key() RoutingKey             { return d.key }
func (d ChannelDefinition) Revision() uint64            { return d.revision }
func (d ChannelDefinition) Lifecycle() ChannelLifecycle { return d.lifecycle }

// GroupMembershipVersion identifies the exact definition and membership observed together.
// GroupMembershipVersion 标识一同观测到的确切频道定义和成员版本。
type GroupMembershipVersion struct {
	Definition uint64
	Member     uint64
}

// Valid rejects missing or uninitialized versions.
// Valid 拒绝缺失或尚未初始化的版本。
func (v GroupMembershipVersion) Valid() bool { return v.Definition != 0 && v.Member != 0 }
