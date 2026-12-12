// Package dispatch connects the local outbox and server-side publication seam.
// dispatch 包将本地发件箱与服务端发布接口连接起来。
package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

const (
	maxBatch          = 64
	maxLease          = time.Minute
	maxRetryDelay     = 5 * time.Minute
	settlementReserve = 50 * time.Millisecond
)

// MaxPublicationBytes matches the current Centrifuge application JSON limit.
// MaxPublicationBytes 与当前 Centrifuge 应用层 JSON 大小上限一致。
const MaxPublicationBytes = 16 * 1024

var (
	// ErrConfig reports an invalid tenant, worker or dispatch budget.
	// ErrConfig 表示租户、工作标识或调度预算不合法。
	ErrConfig = errors.New("invalid outbox dispatcher configuration")
	// ErrClaim reports unavailable or inconsistent claimed work.
	// ErrClaim 表示认领不可用，或认领数据不一致。
	ErrClaim = errors.New("outbox claim failed")
	// ErrPayload reports unsupported application JSON.
	// ErrPayload 表示应用层 JSON 不受支持。
	ErrPayload = errors.New("invalid outbox publication payload")
	// ErrPublish means the publisher did not confirm success inside its budget.
	// ErrPublish 表示发布方未在给定时限内确认成功。
	ErrPublish = errors.New("outbox publication not confirmed")
	// ErrSettle means the current lease did not record a completion or retry.
	// ErrSettle 表示未能通过当前租约记录完成或重试。
	ErrSettle = errors.New("outbox settlement not confirmed")
)

// Outbox is the local storage seam. Claims retain the memory adapter's opaque
// lease fence until a storage-neutral claim port is introduced.
// Outbox 是本地存储接口。在引入通用认领接口前，保留内存适配器的不透明租约凭证。
type Outbox interface {
	ClaimDue(context.Context, channel.TenantID, string, int, time.Duration) ([]memory.Claim, error)
	Acknowledge(context.Context, memory.Claim) error
	Retry(context.Context, memory.Claim, time.Duration) error
}

var _ Outbox = (*memory.Repository)(nil)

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
	outbox    Outbox
	publisher Publisher
	config    Config
}

// New binds a dispatcher to one tenant and validates its budgets.
// New 将调度器绑定到一个租户并校验其预算。
func New(outbox Outbox, publisher Publisher, config Config) (*Dispatcher, error) {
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
		batch, err := d.outbox.ClaimDue(claimCtx, d.config.Tenant, d.config.WorkerID, 1, d.config.Lease)
		claimErr := claimCtx.Err()
		cancel()
		if err != nil || claimErr != nil || len(batch) > 1 {
			return stats, errors.Join(problems, ErrClaim, ctx.Err())
		}
		if len(batch) == 0 {
			break
		}
		c := batch[0]
		if !c.MatchesPublication(d.config.Tenant, d.config.WorkerID) ||
			!c.Entry.Route.Valid() || c.Entry.Route.Tenant() != d.config.Tenant ||
			c.Entry.State != memory.Leased || c.Entry.Attempts <= 0 ||
			c.ExpiresAt.IsZero() {
			return stats, errors.Join(problems, ErrClaim)
		}
		stats.Claimed++
		if stats.Claimed == 1 && ctx.Err() == nil {
			d.record(logging.DispatchClaimObserved)
		}
		dispatchErr := d.dispatch(ctx, c, &stats, &observedDisposition)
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

func (d *Dispatcher) dispatch(ctx context.Context, c memory.Claim, stats *Stats, observedDisposition *bool) error {
	expiresAt := c.ExpiresAt
	if leaseCap := time.Now().Add(d.config.Lease); expiresAt.After(leaseCap) {
		expiresAt = leaseCap
	}
	payload, result := EncodePublication(c.Entry.Envelope)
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
		if publishCtx.Err() != nil {
			result = ErrPublish
		} else {
			err := d.publisher.Publish(publishCtx, c.Entry.Route, payload)
			if err != nil || publishCtx.Err() != nil || !time.Now().Before(deadline) {
				result = ErrPublish
			}
		}
		cancel()
	}

	settleCtx, cancel := context.WithDeadline(ctx, expiresAt)
	defer cancel()
	if err := settleCtx.Err(); err != nil {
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

type publication struct {
	MessageID  string    `json:"message_id"`
	Body       string    `json:"body"`
	AcceptedAt time.Time `json:"accepted_at"`
}

// EncodePublication validates and encodes the exact application JSON envelope.
// The byte limit applies after escaping, not just to the original body.
// EncodePublication 校验并编码实际发送的应用层 JSON 信封。字节上限适用于
// 转义后的完整结果，而不只适用于输入正文。
func EncodePublication(envelope message.Envelope) ([]byte, error) {
	body := envelope.Body()
	if envelope.ID().String() == "" || envelope.AcceptedAt().IsZero() ||
		len(body) > MaxPublicationBytes || !utf8.ValidString(body) {
		return nil, ErrPayload
	}
	data, err := json.Marshal(publication{
		MessageID: envelope.ID().String(), Body: body, AcceptedAt: envelope.AcceptedAt().UTC(),
	})
	if err != nil || len(data) > MaxPublicationBytes {
		return nil, ErrPayload
	}
	return data, nil
}
