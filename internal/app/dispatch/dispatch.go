// Package dispatch connects the local outbox and server-side publication seam.
// dispatch 包将本地发件箱与服务端发布接口连接起来。
package dispatch

import (
	"context"
	"errors"
	"time"

	"github.com/lqepoch/nexvox/internal/app/outbox"
	"github.com/lqepoch/nexvox/internal/app/publication"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

const (
	maxBatch          = 64
	maxLease          = time.Minute
	maxRetryDelay     = 5 * time.Minute
	settlementReserve = 50 * time.Millisecond
)

var (
	// ErrConfig reports an invalid tenant, worker or dispatch budget.
	// ErrConfig 表示租户、工作标识或调度预算不合法。
	ErrConfig = errors.New("invalid outbox dispatcher configuration")
	// ErrClaim reports unavailable or inconsistent claimed work.
	// ErrClaim 表示认领不可用，或认领数据不一致。
	ErrClaim = errors.New("outbox claim failed")
	// ErrPublish means the publisher did not confirm success inside its budget.
	// ErrPublish 表示发布方未在给定时限内确认成功。
	ErrPublish = errors.New("outbox publication not confirmed")
	// ErrSettle means the current lease did not record a completion or retry.
	// ErrSettle 表示未能通过当前租约记录完成或重试。
	ErrSettle = errors.New("outbox settlement not confirmed")
)

// Publisher matches the server-only Centrifuge publication method.
// Implementations must honor context cancellation for bounded execution.
// Publisher 匹配 Centrifuge 的服务端发布方法。实现方必须遵守上下文取消，
// 才能保证调用时长受控。
type Publisher interface {
	Publish(context.Context, channel.WorldChannelKey, []byte) error
}

// DiagnosticRecorder accepts typed events without blocking dispatch.
// DiagnosticRecorder 接收类型化事件，不阻塞调度。
type DiagnosticRecorder interface {
	TryLog(logging.Event)
}

// Config specifies one authoritative tenant and the work limits per poll.
// Config 指定一个权威租户及每轮轮询的工作上限。
type Config struct {
	Tenant         channel.TenantID
	WorkerID       string
	BatchSize      int
	Lease          time.Duration
	PublishTimeout time.Duration
	RetryDelay     time.Duration
	Diagnostics    DiagnosticRecorder
}

// Stats separates confirmed broker acknowledgments from retry transitions.
// A successful Retry may exhaust a job rather than schedule it again.
// Stats 将已确认的代理发布和重试状态变更分开。重试成功也可能表示
// 次数已耗尽，并不一定再次安排任务。
type Stats struct {
	Claimed       int
	Acknowledged  int
	RetryRecorded int
}

// Dispatcher runs bounded polls; it does not own a background goroutine.
// Dispatcher 执行有界轮询，不自行启动后台协程。
type Dispatcher struct {
	outbox    outbox.Store
	publisher Publisher
	config    Config
}

// New binds a dispatcher to one tenant and validates its budgets.
// New 将调度器绑定到一个租户并校验其预算。
func New(outbox outbox.Store, publisher Publisher, config Config) (*Dispatcher, error) {
	_, ownerErr := message.ParseID(config.WorkerID)
	if outbox == nil || publisher == nil || config.Tenant.String() == "" || ownerErr != nil ||
		config.BatchSize <= 0 || config.BatchSize > maxBatch || config.Lease <= settlementReserve || config.Lease > maxLease ||
		config.PublishTimeout <= 0 || config.PublishTimeout > config.Lease-settlementReserve ||
		config.RetryDelay <= 0 || config.RetryDelay > maxRetryDelay {
		return nil, ErrConfig
	}
	return &Dispatcher{outbox: outbox, publisher: publisher, config: config}, nil
}

// RunOnce takes one fresh lease per attempt; no queued claim spends its lease
// waiting behind another publication. Only confirmed in-budget publishes are
// acknowledged. Reclaims may publish duplicates; consumers deduplicate by ID.
// RunOnce 每次只认领一个新租约，避免其他租约在排队时耗尽。仅确认在时限内
// 发布成功的消息。重新认领可能导致重复发布，消费者应按消息标识去重。
func (d *Dispatcher) RunOnce(ctx context.Context) (Stats, error) {
	var stats Stats
	var problems error
	var observedDisposition bool
	for range d.config.BatchSize {
		if err := ctx.Err(); err != nil {
			return stats, errors.Join(problems, err)
		}
		claimCtx, cancel := context.WithTimeout(ctx, d.config.PublishTimeout)
		if !dispatchContextCurrent(claimCtx, time.Now()) {
			cancel()
			return stats, errors.Join(problems, ErrClaim, ctx.Err())
		}
		batch, err := d.outbox.ClaimDue(claimCtx, d.config.Tenant, d.config.WorkerID, 1, d.config.Lease)
		claimCurrent := dispatchContextCurrent(claimCtx, time.Now())
		cancel()
		if err != nil || !claimCurrent || len(batch) > 1 {
			return stats, errors.Join(problems, ErrClaim, ctx.Err())
		}
		if len(batch) == 0 {
			break
		}
		c := batch[0]
		if c == nil {
			return stats, errors.Join(problems, ErrClaim)
		}
		snapshot, ok := c.PublicationFor(d.config.Tenant, d.config.WorkerID)
		if !ok || !snapshot.Route.Valid() || snapshot.Route.Tenant() != d.config.Tenant || snapshot.ExpiresAt.IsZero() {
			return stats, errors.Join(problems, ErrClaim)
		}
		stats.Claimed++
		if stats.Claimed == 1 && ctx.Err() == nil {
			d.record(logging.DispatchClaimObserved)
		}
		dispatchErr := d.dispatch(ctx, c, snapshot, &stats, &observedDisposition)
		problems = errors.Join(problems, dispatchErr)
		if errors.Is(dispatchErr, ErrSettle) {
			return stats, problems
		}
	}
	return stats, errors.Join(problems, ctx.Err())
}

func (d *Dispatcher) record(code logging.Code) {
	if d.config.Diagnostics != nil {
		d.config.Diagnostics.TryLog(logging.Event{Module: logging.Message, Code: code})
	}
}

func (d *Dispatcher) dispatch(ctx context.Context, c outbox.Claim, snapshot outbox.Publication, stats *Stats, observedDisposition *bool) error {
	expiresAt := snapshot.ExpiresAt
	if leaseCap := time.Now().Add(d.config.Lease); expiresAt.After(leaseCap) {
		expiresAt = leaseCap
	}
	payload, result := publication.Encode(snapshot.Envelope)
	if result == nil {
		// Preserve lease time for settlement. Check the clock after Publish too:
		// a publisher returning nil after its deadline is ambiguous.
		// 给结算预留租约时间。发布后再次查看时钟：超时后返回成功仍不确定。
		deadline := time.Now().Add(d.config.PublishTimeout)
		limit := expiresAt.Add(-settlementReserve)
		if limit.Before(deadline) {
			deadline = limit
		}
		publishCtx, cancel := context.WithDeadline(ctx, deadline)
		if !dispatchContextCurrent(publishCtx, time.Now()) {
			result = ErrPublish
		} else {
			err := d.publisher.Publish(publishCtx, snapshot.Route, payload)
			if err != nil || !dispatchContextCurrent(publishCtx, time.Now()) {
				result = ErrPublish
			}
		}
		cancel()
	}

	settleCtx, cancel := context.WithDeadline(ctx, expiresAt)
	defer cancel()
	if !dispatchContextCurrent(settleCtx, time.Now()) {
		return errors.Join(result, ErrSettle, ctx.Err())
	}
	if result != nil {
		if err := d.outbox.Retry(settleCtx, c, d.config.RetryDelay); err != nil {
			return errors.Join(result, ErrSettle, ctx.Err())
		}
		stats.RetryRecorded++
		// Retry may exhaust the job. Only a timely confirmation is diagnostic evidence.
		// Retry 可能耗尽任务；只有按时返回的确认才构成诊断证据。
		deadline, _ := settleCtx.Deadline()
		if !*observedDisposition && settleCtx.Err() == nil && time.Now().Before(deadline) {
			*observedDisposition = true
			d.record(logging.DispatchRetryDispositionRecorded)
		}
		return result
	}
	if err := d.outbox.Acknowledge(settleCtx, c); err != nil {
		return errors.Join(ErrSettle, ctx.Err())
	}
	stats.Acknowledged++
	return nil
}

func dispatchContextCurrent(ctx context.Context, now time.Time) bool {
	// Observe the effective parent deadline even if its timer has not fired.
	// 即使计时器尚未触发，也要遵守继承后的实际截止时刻。
	deadline, bounded := ctx.Deadline()
	return bounded && ctx.Err() == nil && now.Before(deadline)
}
