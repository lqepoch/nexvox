package protectedruntime

import (
	"context"
	"errors"
	"time"

	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// ErrWorldStream reports a local stream startup or runtime failure without provider details.
// ErrWorldStream 报告本地流启动或运行失败，不暴露提供方细节。
var ErrWorldStream = errors.New("protected World stream owner failed")

// WorldStreamPrepare prepares one exact local source without starting it or invoking dispatch.
// The returned runner must honor its separate lifetime context.
// WorldStreamPrepare 准备一个确切的本地数据源，不启动轮询或调用投递方法。
// 返回的运行函数必须遵循独立的生命周期上下文。
type WorldStreamPrepare func(
	context.Context, channel.WorldChannelKey,
	func(context.Context, channel.WorldChannelKey, message.ID, string) error,
) (func(context.Context) error, error)

// LeasedWorldStreamPrepare prepares a leased local source using the host's dispatch scope.
// LeasedWorldStreamPrepare 使用宿主提供的投递作用域准备带租约的本地数据源。
type LeasedWorldStreamPrepare func(context.Context, channel.WorldChannelKey, worldruntime.ProtectedDispatchScope) (func(context.Context) error, error)

// OwnedAudienceRepairPrepare prepares local due repair without owning a Streams cursor.
// OwnedAudienceRepairPrepare 准备本地到期修复，不持有数据流游标。
type OwnedAudienceRepairPrepare func(context.Context, channel.WorldChannelKey, worldruntime.ProtectedAudienceDispatchScope) (func(context.Context) error, error)

func startWorldStream(owner context.Context, audience *worldruntime.AudienceOwner, route channel.WorldChannelKey, run func(context.Context) error) <-chan error {
	result := make(chan error, 1)
	go func() {
		// The listener may admit sessions before the first fresh audience grant is observed.
		// 监听器可能在观察到首个新鲜接收方授权前就已接纳会话。
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for owner.Err() == nil && audience.Revision(route) == 0 {
			select {
			case <-owner.Done():
			case <-tick.C:
			}
		}
		if err := owner.Err(); err != nil {
			result <- err
			return
		}
		result <- run(owner)
	}()
	return result
}
