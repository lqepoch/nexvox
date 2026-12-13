package sessionregistry

import (
	"container/list"
	"context"
)

// MaxRecheckBatch bounds the number of principals one periodic pass may attempt.
// MaxRecheckBatch 限定一次定期复核最多尝试的主体数。
const MaxRecheckBatch = 32

// RecheckResult counts attempts, not remote status or physical socket closure.
// RecheckResult 记录尝试次数，不代表远端状态或套接字物理关闭。
type RecheckResult struct {
	Attempted   int
	Unavailable int
	Reconciliation
}

// RecheckNext rotates through registered principals and reads authority outside the registry lock.
// RecheckNext 轮转复核已登记主体，在注册表锁之外读取权威来源。
// An unavailable principal is retried on a later rotation without blocking the rest of this pass.
// 权威来源暂不可用的主体在后续轮转中重试，不阻塞本轮其余主体。
func (r *Registry) RecheckNext(ctx context.Context, limit int) (RecheckResult, error) {
	if r == nil || r.authority == nil {
		return RecheckResult{}, ErrInvalid
	}
	return r.rotate(ctx, limit, &r.rotation, &r.sweeping, r.Reconcile)
}

// ExpireNext requests local lease closure without consulting generation authority.
// ExpireNext 无须查询代次权威即可请求关闭本地租约过期连接。
func (r *Registry) ExpireNext(ctx context.Context, limit int) (RecheckResult, error) {
	if r == nil || r.cfg.FreshnessLease == 0 {
		return RecheckResult{}, ErrInvalid
	}
	return r.rotate(ctx, limit, &r.expiration, &r.expiring, r.recheckExpired)
}

func (r *Registry) rotate(ctx context.Context, limit int, rotation *list.List, running *bool, step func(context.Context, Principal) (Reconciliation, error)) (RecheckResult, error) {
	var result RecheckResult
	if ctx == nil || limit < 1 || limit > MaxRecheckBatch {
		return result, ErrInvalid
	}
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	r.mu.Lock()
	if *running {
		r.mu.Unlock()
		return result, ErrUnavailable
	}
	*running = true
	count := min(limit, rotation.Len())
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		*running = false
		r.mu.Unlock()
	}()

	for range count {
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		r.mu.Lock()
		next := rotation.Front()
		if next == nil {
			r.mu.Unlock()
			break
		}
		p := next.Value.(Principal)
		rotation.MoveToBack(next)
		r.mu.Unlock()
		result.Attempted++
		local, err := step(ctx, p)
		result.Notified += local.Notified
		result.Failed += local.Failed
		result.Pending += local.Pending
		if err != nil {
			result.Unavailable++
		}
	}
	return result, ctx.Err()
}
