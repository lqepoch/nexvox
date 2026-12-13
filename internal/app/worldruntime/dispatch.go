package worldruntime

import (
	"context"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// ProtectedDispatch is the trusted durable owner for one known protected intent.
// ProtectedDispatch 是单个已知受保护意图的可信持久化所有者。
type ProtectedDispatch interface {
	DispatchExact(context.Context, channel.WorldChannelKey, message.ID, string, ProtectedPublication) error
	RecoverExact(context.Context, channel.WorldChannelKey, message.ID, string, ProtectedPublication) error
}

// ProtectedPublication returns broker acceptance only, never a peer acknowledgement.
// ProtectedPublication 仅返回中间件是否接收，绝不返回对端确认。
type ProtectedPublication func(context.Context, channel.WorldChannelKey, message.Envelope) error
