package send

import (
	"context"
	"errors"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
)

type memoryAppender struct {
	repo *memory.Repository
}

// NewMemoryAppender wraps volatile memory commits without a durability claim.
// NewMemoryAppender 适配易失性内存提交，不声明持久性。
func NewMemoryAppender(repo *memory.Repository) (Appender, error) {
	if repo == nil {
		return nil, ErrInvalid
	}
	return memoryAppender{repo: repo}, nil
}

func (a memoryAppender) Append(ctx context.Context, route channel.WorldChannelKey, actor, idempotencyKey string, envelope message.Envelope) (CommitReceipt, error) {
	receipt, err := a.repo.Append(ctx, route, actor, idempotencyKey, envelope)
	switch {
	case errors.Is(err, memory.ErrConflict):
		return CommitReceipt{}, ErrConflict
	case err != nil:
		return CommitReceipt{}, ErrUnavailable
	default:
		return CommitReceipt{Route: receipt.Route, Envelope: receipt.Envelope}, nil
	}
}
