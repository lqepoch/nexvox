// Package send accepts authorized messages before handing them to the outbox.
// send 包在将消息交给发件箱之前执行授权接收。
package send

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lqepoch/nexvox/internal/app/publication"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const maxTimeout = 5 * time.Second

var (
	// ErrInvalid rejects a malformed request or nonportable publication.
	// ErrInvalid 表示请求格式有误或消息无法在所需协议上传输。
	ErrInvalid = errors.New("invalid send request")
	// ErrDenied rejects missing or insufficient authority.
	// ErrDenied 表示缺少权威授权或授权不足。
	ErrDenied = errors.New("send denied")
	// ErrConflict is a conflicting idempotent request or message identifier.
	// ErrConflict 表示幂等请求或消息标识发生冲突。
	ErrConflict = errors.New("send conflict")
	// ErrUnavailable means acceptance could not be confirmed. Retry the same
	// logical request and idempotency key when appropriate.
	// ErrUnavailable 表示无法确认是否接收；适时使用相同逻辑请求和幂等键重试。
	ErrUnavailable = errors.New("send acceptance unavailable")
)

// RateLimited carries the bounded remaining wait for a new otherwise admissible append.
// RateLimited 携带本可接收的新请求须等待的有界剩余时间。
type RateLimited struct{ RetryAfter time.Duration }

func (RateLimited) Error() string { return "send acceptance rate limited" }

// VerifiedActor is supplied by trusted server authentication, never by a
// request DTO. Subject is the canonical account identity in this tenant, not
// an unchecked user-supplied value or an unqualified raw issuer subject.
// VerifiedActor 由可信服务端认证提供，不能由请求数据指定。Subject 是租户内
// 规范账户标识，不是未经核验的输入，也不是未区分签发方的原始 subject。
type VerifiedActor struct {
	Tenant  channel.TenantID
	Subject string
}

// Command contains client operation data, separate from authenticated identity.
// Command 保存客户端操作数据，与已认证身份分离。
type Command struct {
	Route          channel.WorldChannelKey
	IdempotencyKey string
	Body           string
	ReplyTo        message.ID
}

// Authorizer checks current send permission on this exact actor and channel.
// It must honor cancellation and not substitute a cached or default grant.
// Authorizer 校验确切主体与频道的当前发送权限。必须响应取消，不得使用缓存的
// 旧授权或默认授权替代权威查询。
type Authorizer interface {
	AuthorizeSend(context.Context, VerifiedActor, channel.WorldChannelKey) error
}

// CommitReceipt identifies the original local commit, including on replay.
// CommitReceipt 标识原始本地提交，在重放时也返回该回执。
type CommitReceipt struct {
	Route    channel.WorldChannelKey
	Envelope message.Envelope
}

// Appender atomically accepts the message and its outbox record. To indicate a
// semantic conflict it returns ErrConflict. It must honor cancellation.
// Appender 原子接收消息及其发件箱记录。语义冲突时返回 ErrConflict，且必须响应取消。
type Appender interface {
	Append(context.Context, channel.WorldChannelKey, string, string, message.Envelope) (CommitReceipt, error)
}

// Config supplies the operation budget and injected time/ID sources.
// Now must return promptly; NewID must honor cancellation.
// Config 提供操作预算以及可注入的时间与标识来源。Now 必须快速返回；NewID 必须响应取消。
type Config struct {
	Timeout time.Duration
	Now     func() time.Time
	NewID   func(context.Context) (message.ID, error)
	// CheckContent is an optional trusted rejection policy, evaluated even on retries.
	// CheckContent 是可选的可信拒绝策略，重试仍会执行校验。
	CheckContent func(context.Context, string) error
}

// Result carries only acceptance evidence and the original ID and timestamp.
// Result 只包含接收凭证，以及原始消息标识与接收时刻。
type Result struct {
	MessageID  message.ID
	AcceptedAt time.Time
	Delivery   message.Delivery
}

// Service is a fail-closed send acceptance use case.
// Service 是默认拒绝的消息接收用例。
type Service struct {
	authorize Authorizer
	append    Appender
	config    Config
	protected bool
}

// New requires explicit policy, storage, and a bounded time/ID configuration.
// New 要求明确的授权策略、存储和有界的时间与标识配置。
func New(authorize Authorizer, appendTo Appender, config Config) (*Service, error) {
	if authorize == nil {
		return nil, ErrDenied
	}
	if appendTo == nil || config.Now == nil || config.NewID == nil || config.Timeout <= 0 || config.Timeout > maxTimeout {
		return nil, ErrInvalid
	}
	return &Service{authorize: authorize, append: appendTo, config: config}, nil
}

// Send authorizes every attempt, including replays, before allowing an append.
// Volatile local acceptance is not persistence, publication, delivery or read evidence.
// Send 在允许追加前对每次请求重新授权，包括重放。易失的本地接收不代表
// 持久化、发布、送达或已读。
func (s *Service) Send(ctx context.Context, actor VerifiedActor, cmd Command) (Result, error) {
	if s.authorize == nil {
		return Result{}, ErrDenied
	}
	if _, err := message.ParseID(actor.Subject); err != nil || actor.Tenant.String() == "" {
		return Result{}, ErrDenied
	}
	if !cmd.Route.Valid() {
		return Result{}, ErrInvalid
	}
	if cmd.Route.Tenant() != actor.Tenant {
		return Result{}, ErrDenied
	}
	if cmd.ReplyTo != (message.ID{}) && !s.protected {
		return Result{}, ErrInvalid
	}
	if _, err := message.ParseID(cmd.IdempotencyKey); err != nil || len(cmd.Body) > publication.MaxBytes ||
		!utf8.ValidString(cmd.Body) || strings.TrimSpace(cmd.Body) == "" {
		return Result{}, ErrInvalid
	}
	if ctx == nil {
		return Result{}, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, s.config.Timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return Result{}, errors.Join(ErrUnavailable, err)
	}
	id, idErr := s.config.NewID(ctx)
	if err := ctx.Err(); err != nil {
		return Result{}, errors.Join(ErrUnavailable, err)
	}
	if idErr != nil {
		return Result{}, ErrUnavailable
	}
	var envelope message.Envelope
	var err error
	now := s.config.Now()
	if cmd.ReplyTo == (message.ID{}) {
		envelope, err = message.NewEnvelope(id, cmd.Body, now)
	} else {
		envelope, err = message.NewReplyEnvelope(id, cmd.Body, now, cmd.ReplyTo)
	}
	if err != nil {
		return Result{}, ErrUnavailable
	}
	if _, err := publication.Encode(envelope); err != nil {
		return Result{}, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return Result{}, errors.Join(ErrUnavailable, err)
	}

	policyErr := s.authorize.AuthorizeSend(ctx, actor, cmd.Route)
	if err := ctx.Err(); err != nil {
		return Result{}, errors.Join(ErrUnavailable, err)
	}
	if policyErr != nil {
		if s.protected && errors.Is(policyErr, ErrUnavailable) {
			return Result{}, ErrUnavailable
		}
		// Upstream details may contain credential or authority data.
		// 上游错误细节可能包含凭证或权限数据。
		return Result{}, ErrDenied
	}

	if s.config.CheckContent != nil {
		contentErr := s.config.CheckContent(ctx, cmd.Body)
		deadline, _ := ctx.Deadline()
		if err := ctx.Err(); err != nil {
			return Result{}, errors.Join(ErrUnavailable, err)
		}
		if !time.Now().Before(deadline) {
			return Result{}, ErrUnavailable
		}
		if contentErr != nil {
			return Result{}, ErrDenied
		}
	}

	receipt, appendErr := s.append.Append(ctx, cmd.Route, actor.Subject, cmd.IdempotencyKey, envelope)
	if err := ctx.Err(); err != nil {
		return Result{}, errors.Join(ErrUnavailable, err)
	}
	var limited RateLimited
	switch {
	case errors.As(appendErr, &limited) && limited.RetryAfter > 0 && limited.RetryAfter <= time.Minute:
		return Result{}, limited
	case errors.Is(appendErr, ErrConflict):
		return Result{}, ErrConflict
	case errors.Is(appendErr, ErrDenied) && s.protected:
		return Result{}, ErrDenied
	case appendErr != nil:
		return Result{}, ErrUnavailable
	}
	if receipt.Route != cmd.Route || receipt.Envelope.Body() != cmd.Body || receipt.Envelope.ReplyTarget() != cmd.ReplyTo {
		return Result{}, ErrUnavailable
	}
	if _, err := publication.Encode(receipt.Envelope); err != nil {
		return Result{}, ErrUnavailable
	}
	return Result{
		MessageID: receipt.Envelope.ID(), AcceptedAt: receipt.Envelope.AcceptedAt(),
		Delivery: message.StartDelivery(false),
	}, nil
}
