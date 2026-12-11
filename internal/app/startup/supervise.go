package startup

import (
	"context"
	"errors"
	"time"
)

// ErrDependencyExited means a mandatory dependency terminated while supervised.
// ErrDependencyExited 表示一个必需依赖项在被监督时退出。
var ErrDependencyExited = errors.New("mandatory dependency exited")

// Supervise waits for the owner context or one mandatory dependency's completion.
// Call it after Start succeeds, with exclusive ownership of Stop and a channel
// closed on actual dependency exit. It creates no goroutine. The coordinator's
// configured drain and cleanup budgets bound shutdown independently of the owner.
// Supervise 等待所有者取消或一个必需依赖项退出。请在 Start 成功后调用，并独占 Stop；
// 该通道须在依赖项实际退出时关闭。本方法不启动协程，关闭时限独立于所有者上下文。
func (c *Coordinator) Supervise(ctx context.Context, exited <-chan struct{}) error {
	if c == nil || ctx == nil || exited == nil {
		return ErrState
	}
	c.mu.Lock()
	ready := c.state == running
	c.mu.Unlock()
	if !ready {
		return ErrState
	}

	var failure error
	select {
	case <-ctx.Done():
	case <-exited:
		// An owner stop racing the exit is an intentional shutdown.
		// 所有者主动停止与依赖退出并发时，视为主动关闭。
		if ctx.Err() == nil {
			failure = ErrDependencyExited
		}
	}
	return errors.Join(failure, c.stopAfterSupervision())
}

func (c *Coordinator) stopAfterSupervision() error {
	// Stop owns the two finite stage budgets. A fresh drain context avoids
	// mistaking a canceled owner for an already-expired drain.
	// Stop 管理两个有限阶段。使用新排空上下文，避免将所有者取消误作排空超时。
	ctx, cancel := context.WithTimeout(context.Background(), c.cfg.DrainBudget+c.cfg.CleanupBudget+time.Second)
	defer cancel()
	return c.Stop(ctx)
}
