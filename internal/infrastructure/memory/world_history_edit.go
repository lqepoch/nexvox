package memory

import (
	"context"
	"strings"
	"unicode/utf8"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

// MaxWorldHistoryEditBytes bounds the single replacement retained per row.
// MaxWorldHistoryEditBytes 限制每条记录所保留的单个替换正文。
const MaxWorldHistoryEditBytes = 4096

const maxWorldHistoryEditRevision = 256

type historyEdit struct {
	revision uint64
	body     string
}

// WorldHistoryEdit owns a volatile overlay, never an edit to the original acceptance.
// WorldHistoryEdit 管理易失覆盖内容，从不修改原始接收记录。
type WorldHistoryEdit struct {
	repo           *Repository
	writer, reader WorldBookmarkGrant
}

// NewWorldHistoryEdit requires the same exact route and its independent history viewer.
// NewWorldHistoryEdit 要求同一路由及其独立历史读取主体。
func (r *Repository) NewWorldHistoryEdit(writer WorldBookmarkGrant) (*WorldHistoryEdit, error) {
	if r == nil || r.cfg.Now == nil || r.cfg.MaxRecords > WorldBookmarkSummaryMaxRows ||
		!writer.Route.Valid() || writer.Route.Tenant() != writer.Actor.Tenant || !validOpaque(writer.Actor.Subject) || writer.Expires.IsZero() {
		return nil, ErrInvalid
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.historyEdit || r.bookmark == nil || r.bookmark.grant.Route != writer.Route || r.bookmark.grant.Actor == writer.Actor {
		return nil, ErrInvalid
	}
	r.historyEdit = true
	return &WorldHistoryEdit{repo: r, writer: writer, reader: r.bookmark.grant}, nil
}

// Read returns the latest visible overlay or revision zero with no body.
// Read 返回最新可见覆盖内容；无覆盖内容时返回修订号零且无正文。
func (h *WorldHistoryEdit) Read(ctx context.Context, actor history.Actor, route channel.WorldChannelKey, id message.ID) (uint64, string, error) {
	if h == nil || h.repo == nil || !bookmarkTimely(ctx) {
		return 0, "", history.ErrUnavailable
	}
	r := h.repo
	r.mu.Lock()
	defer r.mu.Unlock()
	now, err := r.historyGrantNowLocked(ctx, h.reader, actor, route)
	if err != nil {
		return 0, "", err
	}
	row := r.byID[recordKey{tenant: route.Tenant(), id: id}]
	if row == nil || row.entry.Route != route || row.hidden || row.entry.State != Published ||
		!validHistoryTime(row.entry.Envelope.AcceptedAt()) || row.entry.Envelope.AcceptedAt().After(now) {
		return 0, "", history.ErrNotFound
	}
	if _, err := r.historyGrantNowLocked(ctx, h.reader, actor, route); err != nil {
		return 0, "", err
	}
	if row.edit == nil {
		return 0, "", nil
	}
	return row.edit.revision, row.edit.body, nil
}

// Replace uses a compare-and-set revision, with replay only for the exact latest replacement.
// Replace 使用比较交换修订号，且仅重放完全匹配的最新替换。
func (h *WorldHistoryEdit) Replace(ctx context.Context, actor history.Actor, route channel.WorldChannelKey, id message.ID, expected uint64, body string) (uint64, error) {
	if h == nil || h.repo == nil || !bookmarkTimely(ctx) {
		return 0, history.ErrUnavailable
	}
	r := h.repo
	r.mu.Lock()
	defer r.mu.Unlock()
	now, err := r.historyGrantNowLocked(ctx, h.writer, actor, route)
	if err != nil {
		return 0, err
	}
	row := r.byID[recordKey{tenant: route.Tenant(), id: id}]
	if row == nil || row.entry.Route != route || row.author != actor.Subject || row.hidden ||
		!validHistoryTime(row.entry.Envelope.AcceptedAt()) || row.entry.Envelope.AcceptedAt().After(now) {
		return 0, history.ErrNotFound
	}
	if len(body) > MaxWorldHistoryEditBytes || !utf8.ValidString(body) || strings.TrimSpace(body) == "" {
		return 0, ErrInvalid
	}
	if row.entry.State != Published {
		return 0, ErrConflict
	}
	var current uint64
	if row.edit != nil {
		current = row.edit.revision
	}
	if _, err := r.historyGrantNowLocked(ctx, h.writer, actor, route); err != nil {
		return 0, err
	}
	if current != 0 && expected == current-1 && row.edit.body == body {
		return current, nil
	}
	if expected != current || current >= maxWorldHistoryEditRevision {
		return 0, ErrConflict
	}
	row.edit = &historyEdit{revision: current + 1, body: body}
	return current + 1, nil
}
