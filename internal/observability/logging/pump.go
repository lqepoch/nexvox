package logging

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// MaxQueueCapacity bounds the number of scalar events retained by one pump.
// MaxQueueCapacity 限制一个日志泵保留的标量事件数。
const MaxQueueCapacity = 1024

// ErrPumpConfig marks an invalid local diagnostics pump configuration.
// ErrPumpConfig 表示本地诊断日志泵配置无效。
var ErrPumpConfig = errors.New("invalid diagnostic pump configuration")

// PumpStats contains process-local cumulative observations; fields are not read atomically as a group.
// PumpStats 包含进程内累计观测；各字段不作为整体原子读取。
type PumpStats struct {
	Filtered      uint64
	Overflow      uint64
	Closed        uint64
	SinkFailures  uint64
	Invalid       uint64
	ShutdownDrops uint64
}

type pumpCounters struct {
	filtered, overflow, closed, sinkFailures, invalid, shutdownDrops atomic.Uint64
}

// Pump owns one queue and worker for a trusted shared logger. It must not be copied.
// Pump 为可信共享日志器持有一个队列和工作协程，不得复制。
// Producers offer finite scalar events without formatting or I/O.
// 生产者仅提交有限标量事件，不进行格式化或 I/O。
type Pump struct {
	logger *Logger
	queue  chan Event
	stop   chan struct{}
	done   chan struct{}

	stopping atomic.Bool
	abandon  atomic.Bool
	offers   sync.RWMutex
	counters pumpCounters
}

// NewPump starts one sink worker with a positive, bounded event queue.
// NewPump 启动一个输出工作协程，并配置具有正数容量上限的事件队列。
func NewPump(logger *Logger, capacity int) (*Pump, error) {
	if logger == nil || logger.sink == nil || capacity < 1 || capacity > MaxQueueCapacity {
		return nil, ErrPumpConfig
	}
	p := &Pump{
		logger: logger,
		queue:  make(chan Event, capacity),
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	go p.run()
	return p, nil
}

// TryLog makes a best-effort offer without blocking or affecting business results.
// TryLog 尽力提交事件，不阻塞，也不影响业务结果。
func (p *Pump) TryLog(event Event) {
	if p == nil || p.logger == nil {
		return
	}
	if p.stopping.Load() || !p.offers.TryRLock() {
		p.counters.closed.Add(1)
		return
	}
	defer p.offers.RUnlock()
	if p.stopping.Load() {
		p.counters.closed.Add(1)
		return
	}

	level := p.logger.Level()
	if level == Off {
		p.counters.filtered.Add(1)
		return
	}
	_, minimum, _ := event.Code.descriptor()
	if minimum == 0 {
		p.counters.invalid.Add(1)
		return
	}
	if minimum > level {
		p.counters.filtered.Add(1)
		return
	}
	_, validReason := event.Reason.label()
	if event.Module.label() == "" || !validReason {
		p.counters.invalid.Add(1)
		return
	}

	select {
	case p.queue <- event:
	default:
		p.counters.overflow.Add(1)
	}
}

// Stats returns a snapshot of cumulative drops and output failures.
// Stats 返回累计丢弃及输出失败的快照。
func (p *Pump) Stats() PumpStats {
	if p == nil {
		return PumpStats{}
	}
	return PumpStats{
		Filtered: p.counters.filtered.Load(), Overflow: p.counters.overflow.Load(), Closed: p.counters.closed.Load(),
		SinkFailures: p.counters.sinkFailures.Load(), Invalid: p.counters.invalid.Load(), ShutdownDrops: p.counters.shutdownDrops.Load(),
	}
}

// Shutdown stops admission and drains the finite FIFO. If any shutdown caller
// runs out of time, the worker abandons remaining records when it can progress.
// It cannot interrupt arbitrary Write; abandonment counts settle on worker exit.
// Shutdown 停止准入并排空有限 FIFO。若有任一关闭调用超时，工作协程恢复运行后
// 放弃剩余记录。无法中断任意 Write；放弃计数在工作协程退出时确定。
func (p *Pump) Shutdown(ctx context.Context) error {
	if p == nil || p.logger == nil || ctx == nil {
		return ErrPumpConfig
	}
	if ctx.Err() != nil {
		p.abandon.Store(true)
	}
	if p.stopping.CompareAndSwap(false, true) {
		close(p.stop)
	}
	select {
	case <-p.done:
		return nil
	default:
	}
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		p.abandon.Store(true)
		return ctx.Err()
	}
}

func (p *Pump) run() {
	defer close(p.done)
	for {
		if p.stopping.Load() {
			p.drain()
			return
		}
		select {
		case <-p.stop:
			p.drain()
			return
		case event := <-p.queue:
			p.write(event)
		}
	}
}

func (p *Pump) drain() {
	// All pre-stop offers must finish before the finite drain begins.
	// 有限排空开始前，停止前已准入的提交必须完成。
	p.offers.Lock()
	p.offers.Unlock()
	for {
		select {
		case event := <-p.queue:
			p.write(event)
		default:
			return
		}
	}
}

func (p *Pump) write(event Event) {
	if p.abandon.Load() {
		p.counters.shutdownDrops.Add(1)
		return
	}
	filtered, err := p.logger.emit(event)
	switch {
	case filtered:
		p.counters.filtered.Add(1)
	case err != nil:
		p.counters.sinkFailures.Add(1)
	}
}
