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

// ProtectedDispatchRun owns the bounded storage and publication work for one intent.
// ProtectedDispatchRun 管理一条意图的有界存储及发布工作。
type ProtectedDispatchRun func(context.Context, ProtectedPublication) error

// ProtectedDispatchScope admits the whole dispatch operation under one exact runtime route.
// ProtectedDispatchScope 在确切运行路由的约束下准入整个投递操作。
type ProtectedDispatchScope func(context.Context, channel.WorldChannelKey, message.ID, ProtectedDispatchRun) error
