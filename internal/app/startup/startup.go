// Package startup coordinates approved dependencies without opening a listener.
// startup 包协调经批准的依赖项，不打开监听器。
package startup

import (
	"context"
	"errors"
	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
	"sync"
	"time"
)

var (
	// ErrPlan identifies an invalid or incomplete plan.
	// ErrPlan 表示计划无效或不完整。
	ErrPlan = errors.New("invalid startup plan")
	// ErrState identifies an operation invalid in the current stage.
	// ErrState 表示当前阶段不允许该操作。
	ErrState = errors.New("invalid startup state")
	// ErrStart identifies failed mandatory startup or preflight.
	// ErrStart 表示必需的启动或预检失败。
	ErrStart = errors.New("startup failed")
	// ErrDrain identifies incomplete drain; callers may retry.
	// ErrDrain 表示排空未完成；调用方可重试。
	ErrDrain = errors.New("drain incomplete")
	// ErrClose identifies at least one failed cleanup hook.
	// ErrClose 表示至少一个清理钩子失败。
	ErrClose = errors.New("cleanup failed")
)

// Step is a mandatory dependency. Hooks must obey their contexts; Start must
// undo partial acquisition before returning an error. No goroutines are spawned.
// Step 是必需依赖项。钩子必须遵守上下文；启动返回错误前必须撤销部分资源获取。不创建协程。
type Step struct {
	Name                     string
	Start, Close             func(context.Context) error
	StartBudget, CloseBudget time.Duration
}

// Approval is a trusted plan including the exact required order and offline preflight.
// Approval 是可信计划，包括明确的必需顺序和离线预检。
type Approval struct {
	Required                                               []string
	Check                                                  func(context.Context) error
	CheckBudget, StartupBudget, DrainBudget, CleanupBudget time.Duration
}

type stage uint8

const (
	idle stage = iota
	starting
	running
	stopping
	draining
	stopped
)

// Coordinator owns single-use startup and admission; do not copy it.
// Coordinator 管理单次启动和准入；不得复制。
type Coordinator struct {
	mu       sync.Mutex
	state    stage
	cfg      Approval
	steps    []Step
	active   int
	life     lifecycle.Lifecycle
	closeErr error
}

// New snapshots and verifies the full plan without invoking any hooks.
// New 保存并验证完整计划，不执行钩子。
func New(cfg Approval, steps []Step) (*Coordinator, error) {
	if len(steps) == 0 || len(steps) > 32 || len(cfg.Required) != len(steps) || cfg.Check == nil ||
		!bounded(cfg.StartupBudget) || !bounded(cfg.DrainBudget) || !bounded(cfg.CleanupBudget) || !within(cfg.CheckBudget, cfg.StartupBudget) {
		return nil, ErrPlan
	}
	byName := make(map[string]Step, len(steps))
	for _, s := range steps {
		if !validName(s.Name) || s.Start == nil || s.Close == nil || !within(s.StartBudget, cfg.StartupBudget) ||
			!within(s.CloseBudget, cfg.CleanupBudget) {
			return nil, ErrPlan
		}
		if _, exists := byName[s.Name]; exists {
			return nil, ErrPlan
		}
		byName[s.Name] = s
	}
	order := make([]Step, len(steps))
	startup, cleanup := cfg.CheckBudget, time.Duration(0)
	for i, name := range cfg.Required {
		s, ok := byName[name]
		if !ok {
			return nil, ErrPlan
		}
		delete(byName, name)
		order[i] = s
		startup += s.StartBudget
		cleanup += s.CloseBudget
	}
	if startup >= cfg.StartupBudget || cleanup >= cfg.CleanupBudget {
		return nil, ErrPlan
	}
	cfg.Required = nil
	return &Coordinator{cfg: cfg, steps: order}, nil
}

func bounded(d time.Duration) bool           { return d > 0 && d <= time.Minute }
func within(inner, outer time.Duration) bool { return inner > 0 && inner < outer }
func validName(name string) bool {
	if len(name) < 1 || len(name) > 32 {
		return false
	}
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-') {
			return false
		}
	}
	return true
}

// State returns the current admission state for observations.
// State 返回供观察使用的当前准入状态。
func (c *Coordinator) State() lifecycle.State { return c.life.State() }

// Admit reserves a work unit. The caller must release it on completion.
// Admit 预留工作单元。调用方必须在完成后释放。
func (c *Coordinator) Admit() (func(), bool) { return c.life.Admit() }

// Start runs preflight and every dependency in trusted order.
// Start 按可信顺序执行预检和所有依赖项。
func (c *Coordinator) Start(ctx context.Context) error {
	c.mu.Lock()
	if c.state != idle || c.cfg.Check == nil || ctx == nil {
		c.mu.Unlock()
		return ErrState
	}
	c.state = starting
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, c.cfg.StartupBudget)
	defer cancel()
	if ok, timely := invoke(ctx, c.cfg.CheckBudget, c.cfg.Check); !ok || !timely {
		return c.failed()
	}
	for _, s := range c.steps {
		ok, timely := invoke(ctx, s.StartBudget, s.Start)
		if ok {
			c.active++
		}
		if !ok || !timely {
			return c.failed()
		}
	}
	c.mu.Lock()
	if timely(ctx) && c.life.MarkReady() {
		c.state = running
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()
	return c.failed()
}

// Stop revokes admission immediately, waits for admitted work, and closes in reverse.
// A canceled wait is retryable; cleanup runs once and its outcome is final.
// Stop 立即撤销准入，等待已接收工作，并反序关闭。
// 等待取消后可重试；清理只执行一次，结果为最终结果。
func (c *Coordinator) Stop(ctx context.Context) error {
	if ctx == nil {
		return ErrState
	}
	c.mu.Lock()
	switch c.state {
	case running, draining:
		c.state = stopping
		c.life.BeginDrain()
	case stopped:
		err := c.closeErr
		c.mu.Unlock()
		return err
	default:
		c.mu.Unlock()
		return ErrState
	}
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, c.cfg.DrainBudget)
	defer cancel()
	if c.life.Drain(ctx) != nil {
		c.mu.Lock()
		c.state = draining
		c.mu.Unlock()
		return ErrDrain
	}
	return c.cleanup()
}

func (c *Coordinator) failed() error {
	c.life.BeginDrain()
	if c.cleanup() != nil {
		return errors.Join(ErrStart, ErrClose)
	}
	return ErrStart
}

func (c *Coordinator) cleanup() error {
	// Cleanup remains bounded even after caller cancellation.
	// 即使调用方取消，清理仍有明确时限。
	ctx, cancel := context.WithTimeout(context.Background(), c.cfg.CleanupBudget)
	defer cancel()
	var err error
	for c.active > 0 {
		c.active--
		s := c.steps[c.active]
		if ok, timely := invoke(ctx, s.CloseBudget, s.Close); !ok || !timely {
			err = ErrClose
		}
	}
	c.mu.Lock()
	c.state = stopped
	c.closeErr = err
	c.mu.Unlock()
	return err
}

func invoke(parent context.Context, limit time.Duration, f func(context.Context) error) (bool, bool) {
	ctx, cancel := context.WithTimeout(parent, limit)
	defer cancel()
	if !timely(ctx) {
		return false, false
	}
	ok := f(ctx) == nil
	return ok, timely(ctx)
}

func timely(ctx context.Context) bool {
	deadline, hasDeadline := ctx.Deadline()
	return ctx.Err() == nil && (!hasDeadline || time.Now().Before(deadline))
}
