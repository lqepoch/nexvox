package localchat

import (
	"context"
	"crypto/rand"
	"net/http"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/historyroute"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/service/history"
)

// WorldHistoryConfig explicitly admits one shared route's volatile accepted records.
// WorldHistoryConfig 明确允许访问一条共享路由的易失接收记录。
type WorldHistoryConfig struct {
	Route        channel.WorldChannelKey
	Authorize    history.Authorizer
	Bookmark     *memory.WorldBookmarkGrant
	ViewerVerify func(context.Context, string) (Identity, error)
	Hide         *memory.WorldHistoryHideGrant
	Edit         *memory.WorldBookmarkGrant
}

func buildWorldHistory(repo *memory.Repository, verify verifier, cfg Config) (http.Handler, http.Handler, http.Handler, error) {
	profile := cfg.WorldHistory
	if profile == nil {
		return nil, nil, nil, nil
	}
	if !profile.Route.Valid() || profile.Route.Tenant() != cfg.Dispatch.Tenant || (profile.Authorize == nil) == (profile.Bookmark == nil) {
		return nil, nil, nil, ErrConfig
	}
	if profile.ViewerVerify != nil {
		if profile.Bookmark == nil || cfg.Memory.MaxRecords > memory.WorldBookmarkSummaryMaxRows {
			return nil, nil, nil, ErrConfig
		}
		verify = verifier{verify: profile.ViewerVerify, tenant: cfg.Dispatch.Tenant}
	}
	authority := profile.Authorize
	var bookmark, summary http.Handler
	if grant := profile.Bookmark; grant != nil {
		if grant.CommitOrder && profile.ViewerVerify == nil {
			return nil, nil, nil, ErrConfig
		}
		if grant.Route != profile.Route {
			return nil, nil, nil, ErrConfig
		}
		owner, err := repo.NewWorldBookmark(*grant)
		if err != nil {
			return nil, nil, nil, ErrConfig
		}
		bookmark, err = httpapi.NewWorldBookmarkHandler(verify, owner, profile.Route, cfg.Send.Timeout, cfg.Diagnostics)
		if err != nil {
			return nil, nil, nil, ErrConfig
		}
		if profile.ViewerVerify != nil {
			summary, err = httpapi.NewWorldBookmarkSummaryHandler(verify, owner.Summary, profile.Route, cfg.Send.Timeout, cfg.Diagnostics)
			if err != nil {
				return nil, nil, nil, ErrConfig
			}
		}
		authority = owner
	}
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return nil, nil, nil, ErrConfig
	}
	const defaultPage, maxPage = 20, 32
	adapters, err := historyroute.New(repo, authority, historyroute.Config{
		SharedRoutes: []channel.WorldChannelKey{profile.Route},
		History: history.Config{DefaultPageSize: defaultPage, MaxPageSize: maxPage, Timeout: cfg.Send.Timeout,
			CursorTTL: time.Minute, CursorKey: key[:], Now: cfg.Send.Now},
		Diagnostics: cfg.Diagnostics,
	})
	if err != nil {
		return nil, nil, nil, ErrConfig
	}
	handler, err := httpapi.NewHistoryHandler(verify, adapters.REST(), httpapi.HistoryConfig{
		DefaultPageSize: defaultPage, MaxPageSize: maxPage, Timeout: cfg.Send.Timeout, OnlyRoute: profile.Route, LocalTimeWindow: true,
	})
	if err != nil {
		return nil, nil, nil, ErrConfig
	}
	return handler, bookmark, summary, nil
}

// WorldHistoryHandler is present only for explicitly enabled local shared history.
// WorldHistoryHandler 只在明确启用本地共享历史时存在。
func (c *Chat) WorldHistoryHandler() http.Handler {
	if c == nil || c.worldHistory == nil {
		return nil
	}
	return c.localOnly(c.worldHistory, true)
}

// WorldBookmarkHandler is present only for explicitly enabled local self bookmarks.
// WorldBookmarkHandler 只在明确启用本地个人书签时存在。
func (c *Chat) WorldBookmarkHandler() http.Handler {
	if c == nil || c.worldBookmark == nil {
		return nil
	}
	return c.localOnly(c.worldBookmark, true)
}

// WorldBookmarkSummaryHandler is present only for a dedicated read-only viewer.
// WorldBookmarkSummaryHandler 只为专用只读查看者提供。
func (c *Chat) WorldBookmarkSummaryHandler() http.Handler {
	if c == nil || c.worldBookmarkSummary == nil {
		return nil
	}
	return c.localOnly(c.worldBookmarkSummary, true)
}
