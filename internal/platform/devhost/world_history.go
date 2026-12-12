package devhost

import (
	"context"
	"time"

	"github.com/lqepoch/nexvox/internal/app/localchat"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/service/history"
)

type worldHistoryGrant struct {
	route   channel.WorldChannelKey
	actor   history.Actor
	expires time.Time
}

func (g worldHistoryGrant) AuthorizeHistory(ctx context.Context, actor history.Actor, route channel.WorldChannelKey) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if route != g.route || actor != g.actor || !time.Now().Before(g.expires) {
		return history.ErrNotFound
	}
	return nil
}

func (f fixture) configureWorldHistory(cfg *localchat.Config, expires time.Time) {
	if !f.allowWorldHistory {
		return
	}
	actor := history.Actor{Tenant: f.actor.Tenant, Subject: f.actor.Subject}
	cfg.WorldHistory = &localchat.WorldHistoryConfig{Route: f.scope}
	if f.allowWorldBookmark {
		cfg.WorldHistory.Bookmark = &memory.WorldBookmarkGrant{Route: f.scope, Actor: actor, Expires: expires}
	} else {
		cfg.WorldHistory.Authorize = worldHistoryGrant{route: f.scope, actor: actor, expires: expires}
	}
}
