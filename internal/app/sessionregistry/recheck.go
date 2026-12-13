package sessionregistry

import "context"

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
	var result RecheckResult
	if r == nil || r.authority == nil || ctx == nil || limit < 1 || limit > MaxRecheckBatch {
		return result, ErrInvalid
	}
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	r.mu.Lock()
	if r.sweeping {
		r.mu.Unlock()
		return result, ErrUnavailable
	}
	r.sweeping = true
	count := min(limit, r.rotation.Len())
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.sweeping = false
		r.mu.Unlock()
	}()

	for range count {
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		r.mu.Lock()
		next := r.rotation.Front()
		if next == nil {
			r.mu.Unlock()
			break
		}
		p := next.Value.(Principal)
		r.rotation.MoveToBack(next)
		r.mu.Unlock()
		result.Attempted++
		var expired Reconciliation
		var expiryErr error
		if r.cfg.FreshnessLease != 0 {
			expired, expiryErr = r.recheckExpired(ctx, p)
			if ctx.Err() != nil {
				result.Notified += expired.Notified
				result.Failed += expired.Failed
				result.Pending += expired.Pending
				result.Unavailable++
				return result, ctx.Err()
			}
		}
		local, err := r.Reconcile(ctx, p)
		result.Notified += expired.Notified + local.Notified
		result.Failed += expired.Failed + local.Failed
		result.Pending += max(expired.Pending, local.Pending)
		if err != nil || expiryErr != nil {
			result.Unavailable++
		}
	}
	return result, ctx.Err()
}
