package transporthost

import (
	"context"
	"errors"
	"time"

	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
)

// DrainOwned closes admission, signals owned workers, shuts down HTTP and upgrades,
// then joins workers and tracked commands under one fresh deadline.
// It is called once by the serving owner. signalWorkers must not block;
// awaitWorkers must honor the deadline.
// DrainOwned 关闭准入并通知自有工作协程，随后关闭 HTTP 和升级连接，
// 最后在同一新截止时间内等待工作协程和已跟踪命令。
// 服务所有者仅调用一次；signalWorkers 不得阻塞，awaitWorkers 必须遵守截止时间。
func (h *Host) DrainOwned(owner context.Context, phase *lifecycle.Lifecycle, budget time.Duration,
	signalWorkers func(), awaitWorkers func(context.Context) error) error {
	if h == nil || owner == nil || phase == nil || budget <= 0 || signalWorkers == nil || awaitWorkers == nil {
		return ErrConfiguration
	}
	phase.BeginDrain()
	signalWorkers()
	drain, cancel := context.WithTimeout(context.WithoutCancel(owner), budget)
	defer cancel()
	transportErr := h.Shutdown(drain)
	workerErr := awaitWorkers(drain)
	commandErr := phase.Drain(drain)
	return errors.Join(transportErr, workerErr, commandErr)
}
