// Package gamelift adapts local node lifecycle to the GameLift Go Server SDK.
// gamelift 包将本地节点生命周期适配到 GameLift Go Server SDK。
package gamelift

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/amazon-gamelift/amazon-gamelift-servers-go-server-sdk/v5/model"
	"github.com/amazon-gamelift/amazon-gamelift-servers-go-server-sdk/v5/server"

	"github.com/lqepoch/nexvox/internal/observability/logging"
	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
)

const maxDrainTimeout = 20 * time.Second

var (
	// ErrConfig means local lifecycle configuration is invalid.
	// ErrConfig 表示本地生命周期配置无效。
	ErrConfig = errors.New("invalid GameLift lifecycle configuration")
	// ErrRunOnce means this runtime or the native SDK has already been used.
	// ErrRunOnce 表示此运行器或原生 SDK 已被使用。
	ErrRunOnce = errors.New("GameLift runtime can only be started once")
	// ErrUnhealthy means required local dependencies are not healthy.
	// ErrUnhealthy 表示所需本地依赖不可用。
	ErrUnhealthy = errors.New("GameLift runtime dependencies unhealthy")
	// ErrInit means the Server SDK failed to initialize.
	// ErrInit 表示 Server SDK 初始化失败。
	ErrInit = errors.New("GameLift server SDK initialization failed")
	// ErrReady means the process could not register readiness.
	// ErrReady 表示进程未能注册就绪。
	ErrReady = errors.New("GameLift ProcessReady failed")
	// ErrSession means the game application failed to initialize its session.
	// ErrSession 表示游戏应用初始化会话失败。
	ErrSession = errors.New("GameLift game session startup failed")
	// ErrEnding means shutdown was not acknowledged by the Server SDK.
	// ErrEnding 表示 Server SDK 未确认进程关闭。
	ErrEnding = errors.New("GameLift ProcessEnding failed")
	// ErrDestroy means SDK resources could not be released.
	// ErrDestroy 表示无法释放 SDK 资源。
	ErrDestroy = errors.New("GameLift server SDK cleanup failed")
)

// ServerSDK is the process-side API, not the AWS SDK for Go v2 control plane.
// ServerSDK 是进程侧接口，并非 AWS SDK for Go v2 控制平面。
type ServerSDK interface {
	InitSDK() error
	ProcessReady(server.ProcessParameters) error
	ProcessEnding() error
	Destroy() error
}

// Config supplies the actual bound game-server port and a game-session handler.
// StartSession must honor its context and handle activation only after it has
// initialized the game. This adapter does not itself activate a game session.
// Config 提供游戏服务器已绑定的端口和会话处理函数。StartSession 必须响应
// 上下文取消，并在游戏初始化后才激活会话；适配器不会自行激活。
type Config struct {
	Port         int
	DrainTimeout time.Duration
	StartSession func(context.Context, model.GameSession) error
	// Diagnostics is borrowed from application composition. It does not configure
	// the process-global native GameLift SDK logger.
	// Diagnostics 由应用组装层注入；不配置进程全局的原生 GameLift SDK 日志器。
	Diagnostics *logging.Pump
}

// Runtime runs one GameLift process lifecycle. It does not open a listener.
// Runtime 运行一次 GameLift 进程生命周期，不会自行开启监听。
type Runtime struct {
	sdk              ServerSDK
	life             *lifecycle.Lifecycle
	config           Config
	healthy          atomic.Bool
	startupAdmission sync.Mutex
	ran              atomic.Bool
}

// NewRuntime creates a lifecycle bridge for a fresh, not-ready node.
// NewRuntime 为全新的未就绪节点创建生命周期桥接器。
func NewRuntime(sdk ServerSDK, life *lifecycle.Lifecycle, cfg Config) (*Runtime, error) {
	if sdk == nil || life == nil || life.State() != lifecycle.NotReady ||
		cfg.Port <= 0 || cfg.Port > 65535 || cfg.DrainTimeout <= 0 || cfg.DrainTimeout > maxDrainTimeout || cfg.StartSession == nil {
		return nil, ErrConfig
	}
	return &Runtime{sdk: sdk, life: life, config: cfg}, nil
}

// SetDependenciesHealthy updates health and serializes that update with initial
// local admission. Probe reads remain lock-free and also require local readiness.
// SetDependenciesHealthy 更新健康标记，并与初始本地准入串行化。探针读取仍无锁，
// 且要求本地节点就绪。
func (r *Runtime) SetDependenciesHealthy(healthy bool) {
	r.startupAdmission.Lock()
	defer r.startupAdmission.Unlock()
	r.healthy.Store(healthy)
}

// Run registers process callbacks, awaits a termination signal, and drains
// before notifying GameLift. The wall-clock bound applies to local draining,
// not the native SDK calls (which take no context) or a handler ignoring cancel.
// Run 注册进程回调、等待终止信号，并在通知 GameLift 前排空工作。
// 时间上限只约束本地排空，不约束不支持上下文的原生 SDK 调用或忽略取消的处理函数。
func (r *Runtime) Run(ctx context.Context) error {
	var observed lifecycleObservation
	// The inner lifecycle, including every cleanup defer, must return normally
	// before a terminal diagnostic can be offered. Do not recover its panic.
	// 只有内部生命周期及全部延迟清理均正常返回后，才发送终态诊断；不捕获其 panic。
	result := r.run(ctx, &observed)
	switch {
	case errors.Is(result, ErrUnhealthy), errors.Is(result, ErrInit),
		errors.Is(result, ErrReady), errors.Is(result, ErrSession),
		errors.Is(result, ErrEnding), errors.Is(result, ErrDestroy):
		// This is a coarse lifecycle failure, which can be in local app
		// health or session setup. It is not evidence of a provider outage.
		// 这是粗粒度生命周期故障，也可能出在本地健康或会话初始化，不证明服务商故障。
		r.config.Diagnostics.TryLog(logging.Event{Module: logging.Platform, Code: logging.DependencyUnavailable, Reason: logging.DependencyFailed})
	case observed.drainTimedOut:
		r.config.Diagnostics.TryLog(logging.Event{Module: logging.Platform, Code: logging.DependencyUnavailable, Reason: logging.BudgetExceeded})
	case result == nil && observed.openedAdmission:
		r.config.Diagnostics.TryLog(logging.Event{Module: logging.Platform, Code: logging.ModuleStopped})
	}
	return result
}

type lifecycleObservation struct {
	openedAdmission bool
	drainTimedOut   bool
}

func (r *Runtime) run(ctx context.Context, observed *lifecycleObservation) (result error) {
	if !r.ran.CompareAndSwap(false, true) {
		return ErrRunOnce
	}
	if r.life.State() != lifecycle.NotReady {
		return ErrConfig
	}
	if err := ctx.Err(); err != nil {
		r.life.BeginDrain()
		return err
	}
	if !r.healthy.Load() {
		r.life.BeginDrain()
		return ErrUnhealthy
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopping := make(chan struct{})
	sessions := make(chan model.GameSession, 1)
	var stopOnce sync.Once
	var sessionsMu sync.Mutex
	var gameSessionID string
	var invalidSession atomic.Bool
	var deadline time.Time
	stop := func() {
		stopOnce.Do(func() {
			deadline = time.Now().Add(r.config.DrainTimeout)
			r.life.BeginDrain()
			cancel()
			close(stopping)
		})
	}
	unwatch := context.AfterFunc(ctx, stop)
	defer unwatch()

	readyAttempted := false
	defer func() {
		stop()
		drainCtx, done := context.WithDeadline(context.Background(), deadline)
		defer done()
		drainErr := r.life.Drain(drainCtx)
		observed.drainTimedOut = errors.Is(drainErr, context.DeadlineExceeded)
		result = errors.Join(result, drainErr)
		if invalidSession.Load() {
			result = errors.Join(result, ErrSession)
		}
		// Notify even after an ambiguous registration failure, but never before
		// ProcessReady has been attempted.
		// 即使注册结果不明确，也尝试发送终止通知；但未尝试注册时不发送。
		if readyAttempted && r.sdk.ProcessEnding() != nil {
			result = errors.Join(result, ErrEnding)
		}
		if r.sdk.Destroy() != nil {
			result = errors.Join(result, ErrDestroy)
		}
	}()
	if err := r.sdk.InitSDK(); err != nil {
		if errors.Is(err, ErrRunOnce) {
			return ErrRunOnce
		}
		return ErrInit
	}
	if err := runCtx.Err(); err != nil {
		return err
	}
	if !r.healthy.Load() {
		return ErrUnhealthy
	}
	readyAttempted = true
	if r.sdk.ProcessReady(server.ProcessParameters{
		Port: r.config.Port,
		OnHealthCheck: func() bool {
			return runCtx.Err() == nil && r.healthy.Load() && r.life.State() == lifecycle.Ready
		},
		OnProcessTerminate: stop,
		OnStartGameSession: func(session model.GameSession) {
			// A process owns one session. Reject a different ID rather than
			// accidentally initializing one game while the SDK activates another.
			// 每个进程只拥有一个会话。拒绝不同的标识，避免初始化和激活对应不同游戏。
			sessionsMu.Lock()
			defer sessionsMu.Unlock()
			if runCtx.Err() != nil {
				return
			}
			switch {
			case session.GameSessionID == "", gameSessionID != "" && gameSessionID != session.GameSessionID:
				invalidSession.Store(true)
				stop()
			case gameSessionID == "":
				gameSessionID = session.GameSessionID
				sessions <- session
			}
		},
	}) != nil {
		return ErrReady
	}
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case runCtx.Err() != nil:
		return nil
	}
	opened, err := r.openAdmission()
	if err != nil || !opened {
		return err
	}
	observed.openedAdmission = true
	r.config.Diagnostics.TryLog(logging.Event{Module: logging.Platform, Code: logging.ModuleStarted})

	for {
		select {
		case <-stopping:
			return nil
		case <-ctx.Done():
			return nil
		case session := <-sessions:
			if runCtx.Err() != nil || r.life.State() != lifecycle.Ready {
				return nil
			}
			if !r.healthy.Load() {
				return ErrUnhealthy
			}
			if err := r.config.StartSession(runCtx, session); err != nil && runCtx.Err() == nil {
				return ErrSession
			}
		}
	}
}

// Do not hold this gate across SDK callbacks; callbacks can change health.
// SDK 回调可能更改健康状态，不得跨越 SDK 回调持有此锁。
func (r *Runtime) openAdmission() (bool, error) {
	r.startupAdmission.Lock()
	defer r.startupAdmission.Unlock()
	if !r.healthy.Load() {
		return false, ErrUnhealthy
	}
	return r.life.MarkReady(), nil
}
