package memory

import (
	"context"
	"errors"

	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type sendAppender struct {
	repo *Repository
}

// NewSendAppender wraps volatile memory commits without a durability claim.
// NewSendAppender 适配易失性内存提交，不声明持久性。
func NewSendAppender(repo *Repository) (send.Appender, error) {
	if repo == nil {
		return nil, send.ErrInvalid
	}
	return sendAppender{repo: repo}, nil
}

func (a sendAppender) Append(ctx context.Context, route channel.WorldChannelKey, actor, idempotencyKey string, envelope message.Envelope) (send.CommitReceipt, error) {
	receipt, err := a.repo.Append(ctx, route, actor, idempotencyKey, envelope)
	var limited acceptanceLimited
	switch {
	case errors.As(err, &limited):
		return send.CommitReceipt{}, send.RateLimited{RetryAfter: limited.remaining}
	case errors.Is(err, ErrConflict):
		return send.CommitReceipt{}, send.ErrConflict
	case err != nil:
		return send.CommitReceipt{}, send.ErrUnavailable
	default:
		return send.CommitReceipt{Route: receipt.Route, Envelope: receipt.Envelope}, nil
	}
}
