package publication

import (
	"context"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/lqepoch/nexvox/internal/domain/message"
)

var (
	ErrDirectInvalid     = errors.New("invalid direct publication")
	ErrDirectUnavailable = errors.New("direct publication unavailable")
	// ErrDirectUnconfirmed means invocation occurred; do not retry automatically.
	// ErrDirectUnconfirmed 表示已经调用发布；不得自动重试。
	ErrDirectUnconfirmed = errors.New("direct publication unconfirmed")
)

type DirectConfig struct {
	Timeout time.Duration
	Now     func() time.Time
	NewID   func(context.Context) (message.ID, error)
}

// DirectHooks are scoped to one call by its owning use case. Only that owner
// can check authorization, content, current revision and charge its quota.
// DirectHooks 由拥有用例的单次调用限定。只有拥有者可以验证权限、内容及当前版本，并扣除自己的配额。
type DirectHooks struct {
	Preflight    func(context.Context) (time.Time, error)
	CheckContent func(context.Context) error
	// Encode optionally uses an application-owned, versioned frame; it must not perform I/O.
	// Encode 可选择使用应用拥有的版本化信封，不得执行 I/O。
	Encode  func(message.Envelope) ([]byte, error)
	Admit   func(context.Context, time.Time) error
	Publish func(context.Context, []byte) error
}

// RunDirect executes Class A publication once without a queue or receipt ledger.
// A positive result witnesses only a broker acknowledgment before the caller's
// effective deadline. A synchronous callback that ignores the context can outlive it.
// RunDirect 执行一次 A 级发布，不使用队列或回执账本。
// 成功仅证明代理在实际截止时间前确认发布。忽略上下文的同步回调可能逾时。
func RunDirect(parent context.Context, body string, cfg DirectConfig, hooks DirectHooks) (message.ID, error) {
	if parent == nil || parent.Err() != nil || cfg.Timeout <= 0 || cfg.Timeout > 5*time.Second ||
		cfg.Now == nil || cfg.NewID == nil || hooks.Preflight == nil || hooks.CheckContent == nil ||
		hooks.Admit == nil || hooks.Publish == nil {
		return message.ID{}, ErrDirectUnavailable
	}
	ctx, cancel := context.WithTimeout(parent, cfg.Timeout)
	defer cancel()
	if len(body) == 0 || len(body) > MaxBytes || !utf8.ValidString(body) {
		return message.ID{}, ErrDirectInvalid
	}
	preflightAt, err := hooks.Preflight(ctx)
	if err != nil {
		return message.ID{}, err
	}
	err = hooks.CheckContent(ctx)
	if directExpired(ctx) {
		return message.ID{}, ErrDirectUnavailable
	}
	if err != nil {
		return message.ID{}, err
	}
	id, err := cfg.NewID(ctx)
	if err != nil || directExpired(ctx) {
		return message.ID{}, ErrDirectUnavailable
	}
	now := cfg.Now()
	if now.Before(preflightAt) {
		return message.ID{}, ErrDirectUnavailable
	}
	env, err := message.NewEnvelope(id, body, now)
	if err != nil {
		return message.ID{}, ErrDirectUnavailable
	}
	encode := hooks.Encode
	if encode == nil {
		encode = Encode
	}
	payload, err := encode(env)
	if err != nil || len(payload) == 0 || len(payload) > MaxBytes {
		return message.ID{}, ErrDirectInvalid
	}
	if err := hooks.Admit(ctx, now); err != nil {
		return message.ID{}, err
	}
	// Withhold late results; do not infer that a broker side effect was undone.
	// 不返回迟到的结果，也不推断消息代理的副作用已撤回。
	if directExpired(ctx) {
		return message.ID{}, ErrDirectUnavailable
	}
	if err := hooks.Publish(ctx, payload); err != nil || directExpired(ctx) {
		return message.ID{}, ErrDirectUnconfirmed
	}
	return id, nil
}

func directExpired(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	return !ok || ctx.Err() != nil || !time.Now().Before(deadline)
}
