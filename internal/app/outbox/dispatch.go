// Package outbox defines the application contract for dispatch; it does not own storage.
// outbox 包定义应用层分发契约，不负责存储。
package outbox

import (
	"context"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// Publication is the immutable snapshot needed by the dispatcher, not lease authority.
// Publication 是分发所需的不可变快照，不代表租约权限。
type Publication struct {
	Route     channel.WorldChannelKey
	Envelope  message.Envelope
	ExpiresAt time.Time
}

// Claim is an opaque settlement handle returned only by a trusted Store.
// Claim 是仅由可信 Store 返回的不透明结算凭证。
// PublicationFor validates the snapshot binding, not current lease validity.
// PublicationFor 校验快照绑定，不证明租约当前有效。
type Claim interface {
	PublicationFor(channel.TenantID, string) (Publication, bool)
}

// Store claims bounded work and settles handles that it owns.
// Store 有界认领任务，并结算自己签发的凭证。
// Acknowledgment means broker publication, not delivery to any peer.
// 确认表示消息代理已发布，不代表任何对等端已收到。
type Store interface {
	ClaimDue(context.Context, channel.TenantID, string, int, time.Duration) ([]Claim, error)
	Acknowledge(context.Context, Claim) error
	Retry(context.Context, Claim, time.Duration) error
}
