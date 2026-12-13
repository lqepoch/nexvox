package sessionregistry

import (
	"encoding/base64"
	"errors"
	"time"
)

const (
	// MaxInventoryPage is the public limit, independently of the broker topology.
	// MaxInventoryPage 是独立于中间件拓扑的公开上限。
	MaxInventoryPage = 16
	connectionRefLen = 43
)

// ErrConnectionNotFound conceals unavailable handles belonging to another binding.
// ErrConnectionNotFound 隐藏与其他绑定关联且不可访问的句柄。
var ErrConnectionNotFound = errors.New("connection not found")

// ValidConnectionReference accepts a canonical opaque lookup selector, not authority.
// ValidConnectionReference 验证规范不透明选择符，但不授予权限。
func ValidConnectionReference(s string) bool {
	if len(s) != connectionRefLen {
		return false
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(s)
	return err == nil && len(b) == 32
}

// ConnectionView describes one live chat socket without broker or client-identifying metadata.
// ConnectionView 描述一个实时聊天套接字，不含中间件或客户端标识信息。
type ConnectionView struct {
	Reference   string    `json:"reference"`
	ConnectedAt time.Time `json:"connectedAt"`
}

// InventoryPage describes the observable live scope, not federation-wide presence.
// InventoryPage 只描述可观测连接，不代表整个集群在线状态。
type InventoryPage struct {
	Connections []ConnectionView
	Next        string
	Partial     bool
}
