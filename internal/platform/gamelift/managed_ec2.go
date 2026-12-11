package gamelift

import (
	"sync/atomic"

	"github.com/amazon-gamelift/amazon-gamelift-servers-go-server-sdk/v5/server"

	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
)

var nativeStarted atomic.Bool

// NewManagedEC2 constructs the official SDK bridge without initializing it.
// Calling Run requires a real managed EC2 agent environment and a supervisor
// that can bound non-cancelable SDK calls. Only one bridge can run per process.
// NewManagedEC2 构造官方 SDK 桥接器，但不初始化。只有在真实的托管 EC2
// 代理环境中，并由可限制不可取消调用时长的监督器托管时，才应调用 Run。
// 每个进程只能运行一个桥接器。
func NewManagedEC2(life *lifecycle.Lifecycle, cfg Config) (*Runtime, error) {
	return NewRuntime(&managedEC2{}, life, cfg)
}

type managedEC2 struct {
	ownsNative bool
}

func (s *managedEC2) InitSDK() error {
	if !nativeStarted.CompareAndSwap(false, true) {
		return ErrRunOnce
	}
	s.ownsNative = true
	return server.InitSDK(server.ServerParameters{})
}

func (*managedEC2) ProcessReady(params server.ProcessParameters) error {
	return server.ProcessReady(params)
}

func (*managedEC2) ProcessEnding() error {
	return server.ProcessEnding()
}

func (s *managedEC2) Destroy() error {
	if !s.ownsNative {
		return nil
	}
	return server.Destroy()
}
