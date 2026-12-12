package memory

import (
	"context"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// AcceptanceQuota budgets newly accepted sends for exactly one local actor and route.
// AcceptanceQuota 只限制一个确切本地主体与频道的新接收。
type AcceptanceQuota struct {
	Route       channel.WorldChannelKey
	Actor       string
	MaxMessages int
	Window      time.Duration
}

type acceptanceLimited struct{ remaining time.Duration }

func (acceptanceLimited) Error() string { return "memory send acceptance rate limited" }

func (q AcceptanceQuota) valid() bool {
	return q.Route.Valid() && validOpaque(q.Actor) && q.MaxMessages >= 1 && q.MaxMessages <= 256 &&
		q.Window >= time.Second && q.Window <= time.Minute && q.Window%time.Second == 0
}

// chargeAcceptance runs within Append's lock after replay and all record rejection checks.
// chargeAcceptance 在 Append 持锁且完成重放及记录拒绝检查后执行。
func (r *Repository) chargeAcceptance(ctx context.Context, route channel.WorldChannelKey, actor string) error {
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
	r.quotaSeen = now
	if r.quotaStart.IsZero() || now.Sub(r.quotaStart) >= q.Window {
		r.quotaStart, r.quotaUsed = now, 0
	}
	if r.quotaUsed >= q.MaxMessages {
		return acceptanceLimited{remaining: q.Window - now.Sub(r.quotaStart)}
	}
	r.quotaUsed++
	return nil
}
