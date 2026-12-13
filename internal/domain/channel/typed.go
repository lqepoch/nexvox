package channel

import "time"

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
	KindEvent     ChannelKind = 10
)

func (k ChannelKind) Valid() bool {
	return k == KindWorld || k == KindTrade || k == KindAlliance || k == KindGuild || k == KindParty || k == KindRaid || k == KindMap || k == KindProximity || k == KindSystem || k == KindEvent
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
	opensAt   time.Time
	endsAt    time.Time
}

func NewChannelDefinition(key RoutingKey, revision uint64, state ChannelLifecycle) (ChannelDefinition, bool) {
	if key.Kind() == KindEvent || !validChannelDefinition(key, revision, state) {
		return ChannelDefinition{}, false
	}
	return ChannelDefinition{key: key, revision: revision, lifecycle: state}, true
}

func validChannelDefinition(key RoutingKey, revision uint64, state ChannelLifecycle) bool {
	return key.Valid() && revision != 0 && (state == ChannelActive || state == ChannelArchived)
}

// MaxEventWindow bounds one scheduled occurrence, not the lifespan of its immutable ID.
// MaxEventWindow 限定单次活动时长，不限制其不可变标识的存续时间。
const MaxEventWindow = 7 * 24 * time.Hour

// NewTimedEventDefinition requires a bounded authority-owned active window.
// NewTimedEventDefinition 要求权威方持有一个有界的活动窗口。
func NewTimedEventDefinition(key RoutingKey, revision uint64, state ChannelLifecycle, opensAt, endsAt time.Time) (ChannelDefinition, bool) {
	if key.Kind() != KindEvent || !validChannelDefinition(key, revision, state) ||
		opensAt.IsZero() || endsAt.IsZero() || !endsAt.After(opensAt) || endsAt.Sub(opensAt) > MaxEventWindow {
		return ChannelDefinition{}, false
	}
	return ChannelDefinition{key: key, revision: revision, lifecycle: state, opensAt: opensAt.UTC(), endsAt: endsAt.UTC()}, true
}

// ActiveAt uses the supplied trusted observation time and a half-open event window.
// ActiveAt 使用提供的可信观察时间和左闭右开的活动窗口。
func (d ChannelDefinition) ActiveAt(now time.Time) bool {
	if now.IsZero() || d.lifecycle != ChannelActive || !d.key.Valid() || d.revision == 0 {
		return false
	}
	if d.key.Kind() != KindEvent {
		return true
	}
	return !d.opensAt.IsZero() && !d.endsAt.IsZero() && !now.Before(d.opensAt) && now.Before(d.endsAt)
}

// EventWindow returns the exact scheduled window without granting permission.
// EventWindow 返回确切的活动窗口，但不授予权限。
func (d ChannelDefinition) EventWindow() (time.Time, time.Time, bool) {
	return d.opensAt, d.endsAt, d.key.Kind() == KindEvent && !d.opensAt.IsZero() && d.endsAt.After(d.opensAt)
}

func (d ChannelDefinition) Key() RoutingKey             { return d.key }
func (d ChannelDefinition) Revision() uint64            { return d.revision }
func (d ChannelDefinition) Lifecycle() ChannelLifecycle { return d.lifecycle }

// GroupMembershipVersion identifies the exact definition and membership observed together.
// GroupMembershipVersion 标识一同观测到的确切频道定义和成员版本。
type GroupMembershipVersion struct {
	Definition uint64
	Member     uint64
	EventUntil time.Time
}

// Valid rejects missing or uninitialized versions.
// Valid 拒绝缺失或尚未初始化的版本。
func (v GroupMembershipVersion) Valid() bool { return v.Definition != 0 && v.Member != 0 }

// ValidAt requires a deadline only for scheduled event proof, in addition to exact versions.
// ValidAt 除确切版本外，仅为定时活动权限证明要求截止时间。
func (v GroupMembershipVersion) ValidAt(kind ChannelKind, now time.Time) bool {
	if !v.Valid() || now.IsZero() {
		return false
	}
	if kind == KindEvent {
		return !v.EventUntil.IsZero() && now.Before(v.EventUntil)
	}
	return v.EventUntil.IsZero()
}
