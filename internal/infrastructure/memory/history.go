package memory

import (
	"container/heap"
	"context"
	"sort"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

const maxHistoryLookahead = 1001

// HistoryReader exposes volatile accepted rows only for explicitly opted-in shared routes.
// HistoryReader 仅对明确启用的共享路由公开易失性已接收记录。
// A route-level grant must cover every record on these routes; private/per-record filtering is not implemented here.
// 这些路由的路由级授权必须涵盖所有记录；此处不实现私有或逐记录过滤。
type HistoryReader struct {
	repo   *Repository
	routes map[channel.WorldChannelKey]struct{}
}

var _ history.Reader = (*HistoryReader)(nil)

// NewHistoryReader copies the shared-route allowlist. The history service must reauthorize each request.
// NewHistoryReader 复制共享路由允许列表。历史服务必须对每次请求重新授权。
func NewHistoryReader(repo *Repository, sharedRoutes []channel.WorldChannelKey) (*HistoryReader, error) {
	if repo == nil || repo.cfg.MaxRecords == 0 || len(sharedRoutes) == 0 || len(sharedRoutes) > maxRecords {
		return nil, ErrInvalid
	}
	routes := make(map[channel.WorldChannelKey]struct{}, len(sharedRoutes))
	for _, route := range sharedRoutes {
		if !route.Valid() {
			return nil, ErrInvalid
		}
		if _, exists := routes[route]; exists {
			return nil, ErrInvalid
		}
		routes[route] = struct{}{}
	}
	return &HistoryReader{repo: repo, routes: routes}, nil
}

// ReadHistory returns a bounded sorted copy of accepted rows, not a durability or delivery receipt.
// ReadHistory 返回有界并已排序的接收记录副本，不代表持久化或投递回执。
func (r *HistoryReader) ReadHistory(ctx context.Context, q history.ReadQuery) ([]message.Envelope, error) {
	if ctx == nil || r == nil || r.repo == nil || !validRead(q) {
		return nil, ErrInvalid
	}
	if _, ok := r.routes[q.Route]; !ok {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	records, err := r.repo.acceptedPrefix(ctx, q.Route.Tenant())
	if err != nil {
		return nil, err
	}
	rows, err := selectAcceptedRows(ctx, q, records)
	if err != nil {
		return nil, err
	}
	// Sort only the bounded, caller-owned results; both selection and sorting
	// run after the accepted-record prefix has been captured and unlocked.
	// 只排序归调用方所有的有界结果；选择与排序均在捕获接收记录前缀并解锁后执行。
	sort.Slice(rows, func(i, j int) bool { return newer(rows[i], rows[j]) })
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return rows, nil
}

func validRead(q history.ReadQuery) bool {
	if !q.Route.Valid() || q.Actor.Tenant != q.Route.Tenant() || !validOpaque(q.Actor.Subject) ||
		q.Limit <= 0 || q.Limit > maxHistoryLookahead || !validHistoryTime(q.Window.Through) ||
		(!q.Window.From.IsZero() && (!validHistoryTime(q.Window.From) || q.Window.From.After(q.Window.Through))) {
		return false
	}
	if q.After.ID.String() == "" {
		return q.After.AcceptedAt.IsZero()
	}
	return validHistoryTime(q.After.AcceptedAt) && !q.After.AcceptedAt.After(q.Window.Through) &&
		(q.Window.From.IsZero() || !q.After.AcceptedAt.Before(q.Window.From))
}

func validHistoryTime(at time.Time) bool {
	year := at.UTC().Year()
	return !at.IsZero() && year >= 1 && year <= 9999
}

// acceptedPrefix captures the exact append-only tenant prefix under the lock.
// Subsequent appends extend the list or replace its backing array; neither
// changes an existing index. Scan only immutable Route and Envelope fields.
// acceptedPrefix 在锁内捕获确切的仅追加租户前缀；之后的追加不会更改现有下标。
// 释放锁后仅扫描不可变的 Route 和 Envelope 字段。
func (r *Repository) acceptedPrefix(ctx context.Context, tenant channel.TenantID) ([]*record, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows := r.order[tenant]
	if r.historyHide {
		// Snapshot visible immutable pointers; hide state never escapes the lock.
		// 捕获可见的不可变指针快照；隐藏状态永不离开锁。
		visible := make([]*record, 0, len(rows))
		for _, row := range rows {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if !row.hidden {
				visible = append(visible, row)
			}
		}
		return visible, nil
	}
	return rows[:len(rows):len(rows)], nil
}

func selectAcceptedRows(ctx context.Context, q history.ReadQuery, records []*record) (oldestFirst, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	picked := make(oldestFirst, 0, min(q.Limit, len(records)))
	// The existing tenant index bounds the scan without inspecting other tenants.
	// 使用现有租户索引限制扫描范围，不读取其他租户。
	for _, item := range records {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if item.entry.Route != q.Route {
			continue
		}
		entry := item.entry.Envelope
		at := entry.AcceptedAt()
		if at.After(q.Window.Through) || (!q.Window.From.IsZero() && at.Before(q.Window.From)) {
			continue
		}
		if q.After.ID.String() != "" && (at.After(q.After.AcceptedAt) ||
			(at.Equal(q.After.AcceptedAt) && entry.ID().String() >= q.After.ID.String())) {
			continue
		}
		switch {
		case len(picked) < q.Limit:
			heap.Push(&picked, entry)
		case newer(entry, picked[0]):
			picked[0] = entry
			heap.Fix(&picked, 0)
		}
	}
	return picked, nil
}

func newer(a, b message.Envelope) bool {
	return newerAnchor(a.AcceptedAt(), a.ID(), b.AcceptedAt(), b.ID())
}

func newerAnchor(a time.Time, aID message.ID, b time.Time, bID message.ID) bool {
	if a.Equal(b) {
		return aID.String() > bID.String()
	}
	return a.After(b)
}

type oldestFirst []message.Envelope

func (h oldestFirst) Len() int           { return len(h) }
func (h oldestFirst) Less(i, j int) bool { return newer(h[j], h[i]) }
func (h oldestFirst) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *oldestFirst) Push(value any)    { *h = append(*h, value.(message.Envelope)) }
func (h *oldestFirst) Pop() any {
	last := len(*h) - 1
	value := (*h)[last]
	(*h)[last] = message.Envelope{}
	*h = (*h)[:last]
	return value
}
