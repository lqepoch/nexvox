package protectedruntime

import (
	"context"
	"sync"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

// IdleRecheckConfig bounds one loopback registry sweep; it is not a freshness lease.
// IdleRecheckConfig 限定一次回环注册表复核，不作为会话新鲜度租约。
type IdleRecheckConfig struct {
	Interval time.Duration
	Budget   time.Duration
	Batch    int
}

func (c IdleRecheckConfig) valid(drain time.Duration) bool {
	return c.Interval >= 100*time.Millisecond && c.Interval <= time.Minute &&
		c.Budget > 0 && c.Budget <= 3*time.Second && c.Budget < drain &&
		c.Batch > 0 && c.Batch <= sessionregistry.MaxRecheckBatch
}

func startIdleRecheck(ctx context.Context, registry *sessionregistry.Registry, cfg IdleRecheckConfig, diagnostics httpapi.SendDiagnostics) <-chan struct{} {
	done := make(chan struct{})
	var workers sync.WaitGroup
	workers.Go(func() {
		runIdleSweep(ctx, cfg, registry.RecheckNext, diagnostics)
	})
	if registry.FreshnessLease() != 0 {
		workers.Go(func() {
			runIdleSweep(ctx, cfg, registry.ExpireNext, diagnostics)
		})
	}
	go func() {
		workers.Wait()
		close(done)
	}()
	return done
}

func runIdleSweep(ctx context.Context, cfg IdleRecheckConfig, sweep func(context.Context, int) (sessionregistry.RecheckResult, error), diagnostics httpapi.SendDiagnostics) {
	timer := time.NewTimer(cfg.Interval)
	defer timer.Stop()
	var degraded bool
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		pass, cancel := context.WithTimeout(ctx, cfg.Budget)
		result, err := sweep(pass, cfg.Batch)
		cancel()
		if ctx.Err() != nil {
			return
		}
		failed := err != nil || result.Unavailable != 0
		if failed != degraded && (failed || result.Attempted != 0) {
			degraded = failed
			if diagnostics != nil {
				if failed {
					diagnostics.TryLog(logging.Event{Module: logging.Session, Code: logging.DependencyUnavailable, Reason: logging.DependencyFailed})
				} else {
					diagnostics.TryLog(logging.Event{Module: logging.Session, Code: logging.WorkCompleted})
				}
			}
		}
		timer.Reset(cfg.Interval)
	}
}
