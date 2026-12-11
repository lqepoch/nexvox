// Package lifecycle coordinates node readiness and admission during graceful shutdown.
// lifecycle 包协调节点就绪以及优雅关闭期间的请求准入。
package lifecycle

import (
	"context"
	"math"
	"sync"
)

// State is the lifecycle stage of a node.
// State 表示节点的生命周期阶段。
type State uint8

const (
	// NotReady is the initial stage; new work is rejected.
	// NotReady 是初始阶段；不接收新的工作。
	NotReady State = iota

	// Ready accepts new work until draining starts.
	// Ready 接收新工作，直到开始排空。
	Ready

	// Draining rejects new work and waits for existing work to finish.
	// Draining 拒绝新工作，并等待已接收的工作结束。
	Draining

	// Ended is terminal; no work remains admitted.
	// Ended 是终态；已接收的工作均已结束。
	Ended
)

// Lifecycle admits work only while ready and never reopens after shutdown.
// The zero value is not ready. A Lifecycle must not be copied after first use.
// Lifecycle 仅在就绪状态接收工作，关闭后不会重新开放。
// 零值为未就绪。首次使用后不得复制。
type Lifecycle struct {
	mu      sync.Mutex
	state   State
	active  uint64
	drained chan struct{}
}

// State reports a snapshot for probes. Use Admit, not State, to accept work.
// State 返回供探针使用的快照。接收工作必须调用 Admit，而不是检查 State。
func (l *Lifecycle) State() State {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.state
}

// MarkReady opens admission. Repeated calls while ready succeed, but a draining
// or ended node cannot reopen.
// MarkReady 开放准入。已就绪时重复调用会成功，但排空中或已结束的节点不能重开。
func (l *Lifecycle) MarkReady() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch l.state {
	case NotReady:
		l.state = Ready
		return true
	case Ready:
		return true
	default:
		return false
	}
}

// Admit reserves one unit of work and returns an idempotent completion function.
// The caller must call completion when its work has finished.
// Admit 接收一个工作单元并返回幂等的完成函数。调用方必须在工作结束时调用它。
func (l *Lifecycle) Admit() (complete func(), accepted bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.state != Ready || l.active == math.MaxUint64 {
		return nil, false
	}
	l.active++
	var once sync.Once
	return func() { once.Do(l.complete) }, true
}

func (l *Lifecycle) complete() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.active--
	l.endIfIdle()
}

func (l *Lifecycle) endIfIdle() {
	if l.state == Draining && l.active == 0 {
		l.state = Ended
		close(l.drained)
	}
}

// BeginDrain closes admission and returns a channel closed when work finishes.
// Calls share the same completion signal, including after termination. If there
// is no active work, the lifecycle ends synchronously.
// BeginDrain 关闭准入，并返回在工作结束时关闭的通道。
// 多次调用共享同一个完成信号，终止后也一样。没有活动工作时立即结束。
func (l *Lifecycle) BeginDrain() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch l.state {
	case NotReady, Ready:
		l.drained = make(chan struct{})
		l.state = Draining
		l.endIfIdle()
	}
	return l.drained
}

// Drain closes admission and waits for termination until ctx is done. Cancellation
// only stops the wait: work remains admitted until its completion function runs.
// Drain 关闭准入，并等待终止或 ctx 取消。
// 取消仅停止等待；必须调用已接收工作的完成函数才能释放该工作。
func (l *Lifecycle) Drain(ctx context.Context) error {
	done := l.BeginDrain()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		select {
		case <-done:
			return nil
		default:
			return ctx.Err()
		}
	}
}
