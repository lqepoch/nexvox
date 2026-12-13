package dynamo

import (
	"context"
	"errors"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type sendAppender struct{ repo *Repository }

// NewSendAppender adapts only confirmed DynamoDB acceptance and exact receipt replay.
// NewSendAppender 仅适配已确认的 DynamoDB 接收及精确回执重放。
// It does not claim work, publish, or add delivery milestones.
// 它不认领任务、不发布消息，也不增加投递里程碑。
func NewSendAppender(repo *Repository) (send.Appender, error) {
	if repo == nil || repo.client == nil {
		return nil, send.ErrInvalid
	}
	return sendAppender{repo: repo}, nil
}

func (a sendAppender) Append(ctx context.Context, route channel.WorldChannelKey, actor, key string, envelope message.Envelope) (send.CommitReceipt, error) {
	receipt, err := a.repo.Append(ctx, route, actor, key, envelope)
	switch {
	case errors.Is(err, ErrConflict):
		return send.CommitReceipt{}, send.ErrConflict
	case err != nil:
		return send.CommitReceipt{}, send.ErrUnavailable
	default:
		return send.CommitReceipt{Route: receipt.Route, Envelope: receipt.Envelope}, nil
	}
}

// AppendProtected maps the verified World storage result to the shared send layer.
// AppendProtected 将已核验的世界频道存储结果映射到共享发送层。
func (a *ProtectedWorldAppender) AppendProtected(ctx context.Context, proof identity.WorldSendSession, route channel.WorldChannelKey, key string, env message.Envelope) (send.CommitReceipt, error) {
	r, err := a.Append(ctx, proof, route, key, env)
	switch {
	case errors.Is(err, identity.ErrUnauthenticated):
		return send.CommitReceipt{}, send.ErrDenied
	case errors.Is(err, ErrConflict):
		return send.CommitReceipt{}, send.ErrConflict
	case err != nil:
		return send.CommitReceipt{}, send.ErrUnavailable
	default:
		return send.CommitReceipt{Route: r.Route, Envelope: r.Envelope}, nil
	}
}
