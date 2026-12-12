package localchat

import (
	"context"
	"errors"
	"net/http"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/service/history"
)

func buildWorldHistoryHide(repo *memory.Repository, verify verifier, cfg Config) (http.Handler, error) {
	p := cfg.WorldHistory
	if p == nil || p.Hide == nil {
		return nil, nil
	}
	if p.ViewerVerify == nil || p.Bookmark == nil || p.Hide.Route != p.Route {
		return nil, ErrConfig
	}
	owner, err := repo.NewWorldHistoryHide(*p.Hide)
	if err != nil {
		return nil, ErrConfig
	}
	handler, err := httpapi.NewWorldHistoryHideHandler(verify, func(ctx context.Context, a history.Actor, r channel.WorldChannelKey, id message.ID, v uint64) (uint64, error) {
		revision, err := owner.Hide(ctx, a, r, id, v)
		if errors.Is(err, memory.ErrConflict) {
			return 0, httpapi.ErrConflict
		}
		return revision, err
	}, p.Route, cfg.Send.Timeout, cfg.Diagnostics)
	if err != nil {
		return nil, ErrConfig
	}
	return handler, nil
}

// WorldHistoryHideHandler is exclusive to the opt-in author's history projection.
// WorldHistoryHideHandler 仅供选择启用的作者管理自身消息的历史投影。
func (c *Chat) WorldHistoryHideHandler() http.Handler {
	if c == nil || c.worldHistoryHide == nil {
		return nil
	}
	return c.localOnly(c.worldHistoryHide, true)
}
