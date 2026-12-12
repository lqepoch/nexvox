package memory

import (
	"context"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

// WorldBookmarkSummaryMaxRows is the absolute process-local summary scan bound.
// WorldBookmarkSummaryMaxRows 是本地进程摘要扫描的绝对上限。
const WorldBookmarkSummaryMaxRows = 256
const worldBookmarkSummaryCap = 32

// Summary counts only newer accepted metadata under the same lock as bookmark advances.
// Summary 在推进书签的同一把锁下，只统计较新的接收元数据。
func (b *WorldBookmark) Summary(ctx context.Context, actor history.Actor, route channel.WorldChannelKey) (uint32, bool, error) {
	if b == nil || b.repo == nil || !bookmarkTimely(ctx) {
		return 0, false, history.ErrUnavailable
	}
	b.repo.mu.Lock()
	defer b.repo.mu.Unlock()
	now, err := b.authorizedLocked(ctx, actor, route)
	if err != nil {
		return 0, false, err
	}
	if b.repo.cfg.MaxRecords > WorldBookmarkSummaryMaxRows {
		return 0, false, history.ErrUnavailable
	}
	var count uint32
	more := false
	for _, row := range b.repo.order[route.Tenant()] {
		if !bookmarkTimely(ctx) {
			return 0, false, history.ErrUnavailable
		}
		if row.hidden || row.entry.Route != route {
			continue
		}
		id, at := row.entry.Envelope.ID(), row.entry.Envelope.AcceptedAt()
		if !validHistoryTime(at) || at.After(now) {
			continue
		}
		if b.anchor.ID != (message.ID{}) && !newerAnchor(at, id, b.anchor.AcceptedAt, b.anchor.ID) {
			continue
		}
		if count == worldBookmarkSummaryCap {
			more = true
			break
		}
		count++
	}
	if _, err = b.authorizedLocked(ctx, actor, route); err != nil {
		return 0, false, err
	}
	return count, more, nil
}
