// Package channel defines transport-neutral channel identities.
// Package channel 定义与传输协议无关的频道标识。
package channel

import (
	"errors"
	"fmt"
)

// MaxIDBytes is the maximum encoded length of one identity component.
// MaxIDBytes 是单个标识字段编码后的最大字节数。
const MaxIDBytes = 128

// ErrInvalidID marks a syntactically invalid identity component.
// ErrInvalidID 表示标识字段格式不合法。
var ErrInvalidID = errors.New("invalid channel identity component")

// TenantID identifies a tenant; obtain its value from trusted context.
// TenantID 标识租户；其值应来自可信上下文。
type TenantID struct{ value string }

// WorldID identifies a world within a tenant.
// WorldID 标识租户内的世界。
type WorldID struct{ value string }

// ChannelID identifies a channel within its assigned scope.
// ChannelID 标识所属作用域内的频道。
type ChannelID struct{ value string }

// ParseTenantID validates the syntax of a tenant identifier, not its authority.
// ParseTenantID 仅校验租户标识的格式，不校验权限。
func ParseTenantID(raw string) (TenantID, error) {
	if err := validateComponent("tenant", raw); err != nil {
		return TenantID{}, err
	}
	return TenantID{raw}, nil
}

// ParseWorldID validates the syntax of a world identifier, not its authority.
// ParseWorldID 仅校验世界标识的格式，不校验权限。
func ParseWorldID(raw string) (WorldID, error) {
	if err := validateComponent("world", raw); err != nil {
		return WorldID{}, err
	}
	return WorldID{raw}, nil
}

// ParseChannelID validates the syntax of a channel identifier, not its authority.
// ParseChannelID 仅校验频道标识的格式，不校验权限。
func ParseChannelID(raw string) (ChannelID, error) {
	if err := validateComponent("channel", raw); err != nil {
		return ChannelID{}, err
	}
	return ChannelID{raw}, nil
}

// String returns the original, case-sensitive tenant identifier.
// String 返回保留大小写的原始租户标识。
func (id TenantID) String() string { return id.value }

// String returns the original, case-sensitive world identifier.
// String 返回保留大小写的原始世界标识。
func (id WorldID) String() string { return id.value }

// String returns the original, case-sensitive channel identifier.
// String 返回保留大小写的原始频道标识。
func (id ChannelID) String() string { return id.value }

// WorldChannelKey identifies one world-local channel without concatenating keys.
// WorldChannelKey 用结构化元组标识世界内的频道，不拼接键字符串。
type WorldChannelKey struct {
	tenant  TenantID
	world   WorldID
	channel ChannelID
}

// NewWorldChannelKey rejects uninitialized components. It does not grant access.
// NewWorldChannelKey 拒绝未初始化的字段；构造此键不会授予访问权限。
func NewWorldChannelKey(tenant TenantID, world WorldID, channel ChannelID) (WorldChannelKey, error) {
	switch {
	case tenant.value == "":
		return WorldChannelKey{}, fmt.Errorf("tenant: %w", ErrInvalidID)
	case world.value == "":
		return WorldChannelKey{}, fmt.Errorf("world: %w", ErrInvalidID)
	case channel.value == "":
		return WorldChannelKey{}, fmt.Errorf("channel: %w", ErrInvalidID)
	default:
		return WorldChannelKey{tenant: tenant, world: world, channel: channel}, nil
	}
}

// Valid reports whether the key was initialized with all three components.
// Valid 报告此键是否用三个完整字段初始化。
func (k WorldChannelKey) Valid() bool {
	return k.tenant.value != "" && k.world.value != "" && k.channel.value != ""
}

// Tenant returns the key's tenant identifier.
// Tenant 返回此键的租户标识。
func (k WorldChannelKey) Tenant() TenantID { return k.tenant }

// World returns the key's world identifier.
// World 返回此键的世界标识。
func (k WorldChannelKey) World() WorldID { return k.world }

// Channel returns the key's channel identifier.
// Channel 返回此键的频道标识。
func (k WorldChannelKey) Channel() ChannelID { return k.channel }

func validateComponent(component, raw string) error {
	if len(raw) == 0 || len(raw) > MaxIDBytes {
		return fmt.Errorf("%s: %w", component, ErrInvalidID)
	}
	// Use ASCII alphanumerics, hyphen, and underscore. Never trim or normalize.
	// 仅允许 ASCII 字母、数字、连字符和下划线；不裁剪或规范化输入。
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9', c == '-', c == '_':
		default:
			return fmt.Errorf("%s: %w", component, ErrInvalidID)
		}
	}
	return nil
}
