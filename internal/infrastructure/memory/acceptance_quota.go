package memory

import (
	"context"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// MaxAcceptanceWindowBytes bounds the optional local UTF-8 budget.
// MaxAcceptanceWindowBytes 限制可选的本地 UTF-8 字节预算。
const MaxAcceptanceWindowBytes = 256 * maxBodyBytes

// AcceptanceQuota budgets newly accepted sends for exactly one local actor and route.
// AcceptanceQuota 只限制一个确切本地主体与频道的新接收。
type AcceptanceQuota struct {
	Route       channel.WorldChannelKey
	Actor       string
	MaxMessages int
	// MaxAcceptedBytes is zero only when the byte budget is disabled.
	// MaxAcceptedBytes 仅在未启用字节预算时为零。
	MaxAcceptedBytes int
	Window           time.Duration
}

type acceptanceLimited struct{ remaining time.Duration }

func (acceptanceLimited) Error() string { return "memory send acceptance rate limited" }

func (q AcceptanceQuota) valid() bool {
	return q.Route.Valid() && validOpaque(q.Actor) && q.MaxMessages >= 1 && q.MaxMessages <= 256 &&
		q.MaxAcceptedBytes >= 0 && q.MaxAcceptedBytes <= MaxAcceptanceWindowBytes &&
		q.Window >= time.Second && q.Window <= time.Minute && q.Window%time.Second == 0
}

// chargeAcceptance runs within Append's lock after replay and all record rejection checks.
// chargeAcceptance 在 Append 持锁且完成重放及记录拒绝检查后执行。
func (r *Repository) chargeAcceptance(ctx context.Context, route channel.WorldChannelKey, actor string, bodyBytes int) error {
	q := r.cfg.AcceptanceQuota
	if q == nil || q.Route != route || q.Actor != actor {
		return ctx.Err()
	}
	now := r.cfg.Now()
	if err := ctx.Err(); err != nil {
		return err
	}
	if now.IsZero() || now.Before(r.quotaSeen) {
		return ErrInvalid
	}
	// A body that cannot fit an empty window must not receive a retry hint.
	// 无法放入空窗口的正文不得收到重试提示。
	if q.MaxAcceptedBytes > 0 && bodyBytes > q.MaxAcceptedBytes {
		return ErrInvalid
	}
	r.quotaSeen = now
	if r.quotaStart.IsZero() || now.Sub(r.quotaStart) >= q.Window {
		r.quotaStart, r.quotaUsed, r.quotaBytes = now, 0, 0
	}
	if r.quotaUsed >= q.MaxMessages || q.MaxAcceptedBytes > 0 && bodyBytes > q.MaxAcceptedBytes-r.quotaBytes {
		return acceptanceLimited{remaining: q.Window - now.Sub(r.quotaStart)}
	}
	r.quotaUsed++
	if q.MaxAcceptedBytes > 0 {
		r.quotaBytes += bodyBytes
	}
	return nil
}
