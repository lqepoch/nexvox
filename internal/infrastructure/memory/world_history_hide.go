package memory

import (
	"context"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

// WorldHistoryHideGrant pins the exact locally verified author and route.
// WorldHistoryHideGrant 固定确切的本地已验证作者及路由。
type WorldHistoryHideGrant WorldBookmarkGrant

// WorldHistoryHide owns a history projection only; it cannot revoke a broker frame.
// WorldHistoryHide 只管理历史投影，不能撤回消息代理帧。
type WorldHistoryHide struct {
	repo  *Repository
	grant WorldBookmarkGrant
}

// NewWorldHistoryHide reserves one bounded profile on the same acceptance owner.
// NewWorldHistoryHide 在同一接收权威内保留一个有界配置。
func (r *Repository) NewWorldHistoryHide(grant WorldHistoryHideGrant) (*WorldHistoryHide, error) {
	if r == nil || r.cfg.Now == nil || r.cfg.MaxRecords > WorldBookmarkSummaryMaxRows ||
		!grant.Route.Valid() || grant.Actor.Tenant != grant.Route.Tenant() || !validOpaque(grant.Actor.Subject) || grant.Expires.IsZero() {
		return nil, ErrInvalid
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.historyHide || r.bookmark == nil || r.bookmark.grant.Route != grant.Route ||
		r.bookmark.grant.Actor == grant.Actor {
		return nil, ErrInvalid
	}
	r.historyHide = true
	return &WorldHistoryHide{repo: r, grant: WorldBookmarkGrant(grant)}, nil
}

// Hide marks a broker-confirmed legacy message hidden from future history snapshots.
// Hide 将代理已确认的旧版消息标记为不进入未来历史快照。
func (h *WorldHistoryHide) Hide(ctx context.Context, actor history.Actor, route channel.WorldChannelKey, id message.ID, expected uint64) (uint64, error) {
	if h == nil || h.repo == nil || !bookmarkTimely(ctx) {
		return 0, history.ErrUnavailable
	}
	r := h.repo
	r.mu.Lock()
	defer r.mu.Unlock()
	now, err := r.historyGrantNowLocked(ctx, h.grant, actor, route)
	if err != nil {
		return 0, err
	}
	row := r.byID[recordKey{tenant: route.Tenant(), id: id}]
	if row == nil || row.entry.Route != route || row.author != actor.Subject || !validHistoryTime(row.entry.Envelope.AcceptedAt()) || row.entry.Envelope.AcceptedAt().After(now) {
		return 0, history.ErrNotFound
	}
	// Requiring broker acknowledgment keeps pending, leased or exhausted work unmodified.
	// 要求代理确认，确保待处理、租用中或已耗尽的工作不被修改。
	if row.entry.State != Published || expected != 0 {
		return 0, ErrConflict
	}
	if _, err := r.historyGrantNowLocked(ctx, h.grant, actor, route); err != nil {
		return 0, err
	}
	if !row.hidden {
		row.hidden = true
	}
	return 1, nil
}
