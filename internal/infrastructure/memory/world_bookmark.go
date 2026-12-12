package memory

import (
	"context"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

// WorldBookmarkGrant is one fixed, independently enabled local actor/route.
// WorldBookmarkGrant 是一项固定且独立启用的本地主体及路由授权。
type WorldBookmarkGrant struct {
	Route   channel.WorldChannelKey
	Actor   history.Actor
	Expires time.Time
	// CommitOrder opts in before any acceptance; it does not change history paging.
	// CommitOrder 在接收任何记录前启用，并不改变历史分页。
	CommitOrder bool
}

// WorldBookmark owns one volatile private position under the acceptance repository lock.
// WorldBookmark 在接收仓储锁保护下管理单一易失的私有位置。
type WorldBookmark struct {
	repo          *Repository
	grant         WorldBookmarkGrant
	anchor        history.Anchor
	anchorOrdinal uint64
	lastOrdinal   uint64
}

// NewWorldBookmark reserves one bounded slot in this process owner.
// NewWorldBookmark 在该进程所有者中保留一个有界位置。
func (r *Repository) NewWorldBookmark(grant WorldBookmarkGrant) (*WorldBookmark, error) {
	if r == nil || r.cfg.Now == nil || !grant.Route.Valid() || grant.Route.Tenant() != grant.Actor.Tenant || !validOpaque(grant.Actor.Subject) || grant.Expires.IsZero() {
		return nil, ErrInvalid
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.bookmark != nil || (grant.CommitOrder && len(r.byID) != 0) {
		return nil, ErrConflict
	}
	b := &WorldBookmark{repo: r, grant: grant}
	r.bookmark = b
	return b, nil
}

func bookmarkTimely(ctx context.Context) bool {
	if ctx == nil || ctx.Err() != nil {
		return false
	}
	d, ok := ctx.Deadline()
	return ok && time.Now().Before(d)
}

func (b *WorldBookmark) authorizedLocked(ctx context.Context, actor history.Actor, route channel.WorldChannelKey) (time.Time, error) {
	return b.repo.historyGrantNowLocked(ctx, b.grant, actor, route)
}

func (r *Repository) historyGrantNowLocked(ctx context.Context, grant WorldBookmarkGrant, actor history.Actor, route channel.WorldChannelKey) (time.Time, error) {
	if !bookmarkTimely(ctx) {
		return time.Time{}, history.ErrUnavailable
	}
	if grant.Actor != actor || grant.Route != route {
		return time.Time{}, history.ErrNotFound
	}
	now := r.cfg.Now().UTC()
	if now.IsZero() || now.Before(r.lastNow) || !bookmarkTimely(ctx) {
		return time.Time{}, history.ErrUnavailable
	}
	r.lastNow = now
	if !now.Before(grant.Expires) {
		return time.Time{}, history.ErrNotFound
	}
	return now, nil
}

// AuthorizeHistory is the same immutable local authority used by the bookmark.
// AuthorizeHistory 与书签共用同一不可变的本地授权。
func (b *WorldBookmark) AuthorizeHistory(ctx context.Context, actor history.Actor, route channel.WorldChannelKey) error {
	if b == nil || b.repo == nil || !bookmarkTimely(ctx) {
		return history.ErrUnavailable
	}
	b.repo.mu.Lock()
	defer b.repo.mu.Unlock()
	_, err := b.authorizedLocked(ctx, actor, route)
	return err
}

// Read returns the caller's current position; zero means no saved bookmark.
// Read 返回调用者当前位置；零值表示尚无书签。
func (b *WorldBookmark) Read(ctx context.Context, actor history.Actor, route channel.WorldChannelKey) (history.Anchor, error) {
	return b.bookmark(ctx, actor, route, message.ID{}, false)
}

// Advance saves the greater accepted position, never a read or delivery receipt.
// Advance 保存较大的已接收位置，绝不表示已读或已送达。
func (b *WorldBookmark) Advance(ctx context.Context, actor history.Actor, route channel.WorldChannelKey, id message.ID) (history.Anchor, error) {
	return b.bookmark(ctx, actor, route, id, true)
}

func (b *WorldBookmark) bookmark(ctx context.Context, actor history.Actor, route channel.WorldChannelKey, id message.ID, advance bool) (history.Anchor, error) {
	if b == nil || b.repo == nil || !bookmarkTimely(ctx) {
		return history.Anchor{}, history.ErrUnavailable
	}
	b.repo.mu.Lock()
	defer b.repo.mu.Unlock()
	now, err := b.authorizedLocked(ctx, actor, route)
	if err != nil {
		return history.Anchor{}, err
	}
	next, ordinal := b.anchor, b.anchorOrdinal
	if advance {
		row := b.repo.byID[recordKey{tenant: route.Tenant(), id: id}]
		if row == nil || row.hidden || row.entry.Route != route || row.entry.Envelope.ID() != id {
			return history.Anchor{}, history.ErrNotFound
		}
		stamp := row.entry.Envelope.AcceptedAt()
		if !validHistoryTime(stamp) || stamp.After(now) {
			return history.Anchor{}, history.ErrNotFound
		}
		if b.grant.CommitOrder && row.ordinal == 0 {
			return history.Anchor{}, history.ErrNotFound
		}
		if b.isNewer(row) {
			next, ordinal = history.Anchor{ID: id, AcceptedAt: stamp}, row.ordinal
		}
	}
	if _, err := b.authorizedLocked(ctx, actor, route); err != nil {
		return history.Anchor{}, err
	}
	if advance {
		b.anchor, b.anchorOrdinal = next, ordinal
	}
	if next.ID != (message.ID{}) {
		row := b.repo.byID[recordKey{tenant: route.Tenant(), id: next.ID}]
		if row == nil || row.hidden {
			return history.Anchor{}, nil
		}
	}
	return next, nil
}

func (b *WorldBookmark) isNewer(row *record) bool {
	if b.grant.CommitOrder {
		return row.ordinal > b.anchorOrdinal
	}
	return b.anchor.ID == (message.ID{}) || newerAnchor(row.entry.Envelope.AcceptedAt(), row.entry.Envelope.ID(), b.anchor.AcceptedAt, b.anchor.ID)
}
