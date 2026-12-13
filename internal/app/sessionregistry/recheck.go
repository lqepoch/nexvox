package sessionregistry

import (
	"container/list"
	"context"
	"sync"
)

// MaxRecheckBatch bounds the number of principals one periodic pass may attempt.
// MaxRecheckBatch 限定一次定期复核最多尝试的主体数。
const MaxRecheckBatch = 32

// MaxConcurrentRechecks caps independent authority reads in one registry sweep.
// MaxConcurrentRechecks 限定单次注册表扫描中独立的权威读取数。
const MaxConcurrentRechecks = 4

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
	return r.RecheckBounded(ctx, limit, 1)
}

// RecheckBounded limits concurrent authority reads within the one existing rotation.
// RecheckBounded 限制现有单个轮转内的并发权威读取数。
func (r *Registry) RecheckBounded(ctx context.Context, limit, parallel int) (RecheckResult, error) {
	if r == nil || r.authority == nil || parallel < 1 || parallel > MaxConcurrentRechecks {
		return RecheckResult{}, ErrInvalid
	}
	return r.rotate(ctx, limit, parallel, &r.rotation, &r.sweeping, r.Reconcile)
}

// ExpireNext requests local lease closure without consulting generation authority.
// ExpireNext 无须查询代次权威即可请求关闭本地租约过期连接。
func (r *Registry) ExpireNext(ctx context.Context, limit int) (RecheckResult, error) {
	if r == nil || r.cfg.FreshnessLease == 0 {
		return RecheckResult{}, ErrInvalid
	}
	return r.rotate(ctx, limit, 1, &r.expiration, &r.expiring, r.recheckExpired)
}

func (r *Registry) rotate(ctx context.Context, limit, parallel int, rotation *list.List, running *bool, step func(context.Context, Principal) (Reconciliation, error)) (RecheckResult, error) {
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

	// Assign only as workers become free; cancellation does not consume queued turns.
	// 只在工作协程空闲时分配；取消不会消耗尚未开始的轮次。
	chosen := make(map[Principal]struct{}, count)
	take := func() (Principal, bool) {
		r.mu.Lock()
		defer r.mu.Unlock()
		if ctx.Err() != nil || len(chosen) >= count {
			return Principal{}, false
		}
		for next := rotation.Front(); next != nil; next = next.Next() {
			p := next.Value.(Principal)
			if _, already := chosen[p]; already {
				continue
			}
			chosen[p] = struct{}{}
			rotation.MoveToBack(next)
			return p, true
		}
		return Principal{}, false
	}
	run := func() RecheckResult {
		var local RecheckResult
		for {
			p, ok := take()
			if !ok {
				return local
			}
			local.Attempted++
			outcome, err := step(ctx, p)
			local.Notified += outcome.Notified
			local.Failed += outcome.Failed
			local.Pending += outcome.Pending
			if err != nil {
				local.Unavailable++
			}
		}
	}
	workers := min(parallel, count)
	if workers <= 1 {
		return run(), ctx.Err()
	}
	var group sync.WaitGroup
	results := make([]RecheckResult, workers)
	for i := range workers {
		group.Go(func() { results[i] = run() })
	}
	group.Wait()
	for _, one := range results {
		result.Attempted += one.Attempted
		result.Unavailable += one.Unavailable
		result.Notified += one.Notified
		result.Failed += one.Failed
		result.Pending += one.Pending
	}
	return result, ctx.Err()
}
