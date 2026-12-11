package gamelift

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/amazon-gamelift/amazon-gamelift-servers-go-server-sdk/v5/model"
	"github.com/amazon-gamelift/amazon-gamelift-servers-go-server-sdk/v5/server"

	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
)

func TestDependencyLossBeforeLocalAdmission(t *testing.T) {
	for _, phase := range []string{"initialize", "register"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			var life lifecycle.Lifecycle
			var r *Runtime
			cfg := testConfig()
			cfg.StartSession = func(context.Context, model.GameSession) error {
				t.Error("unhealthy startup initialized a game session")
				return nil
			}
			sdk := &fakeSDK{
				init: func() error {
					if phase == "initialize" {
						r.SetDependenciesHealthy(false)
					}
					return nil
				},
				ready: func(p server.ProcessParameters) error {
					if phase == "register" {
						r.SetDependenciesHealthy(false)
					}
					if p.OnHealthCheck() {
						t.Error("unhealthy startup reported positive health")
					}
					// No game callback: startup should not wait for a session to detect failure.
					// 没有游戏回调：启动失败不应等到有会话时才被检测。
					return nil
				},
			}
			r = runtime(t, sdk, &life, cfg)
			err := r.Run(ctx)
			if !errors.Is(err, ErrUnhealthy) || life.State() != lifecycle.Ended {
				t.Fatalf("lost startup dependencies: err=%v state=%v", err, life.State())
			}
			if phase == "initialize" {
				expectCalls(t, sdk, "InitSDK", "Destroy")
			} else {
				expectCalls(t, sdk, "InitSDK", "ProcessReady", "ProcessEnding", "Destroy")
			}
		})
	}
}
