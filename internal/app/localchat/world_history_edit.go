package localchat

import (
	"context"
	"errors"
	"net/http"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/service/authorization"
	"github.com/lqepoch/nexvox/internal/service/history"
)

func buildWorldHistoryEdit(repo *memory.Repository, verify verifier, cfg Config) (http.Handler, error) {
	p := cfg.WorldHistory
	if p == nil || p.Edit == nil {
		return nil, nil
	}
	if p.ViewerVerify == nil || p.Bookmark == nil || p.Edit.Route != p.Route || cfg.Check == nil {
		return nil, ErrConfig
	}
	owner, err := repo.NewWorldHistoryEdit(*p.Edit)
	if err != nil {
		return nil, ErrConfig
	}
	viewer := verifier{verify: p.ViewerVerify, tenant: cfg.Dispatch.Tenant}
	h, err := httpapi.NewWorldHistoryEditHandler(verify, viewer, owner.Read, func(ctx context.Context, a history.Actor, r channel.WorldChannelKey, id message.ID, expected uint64, body string) (uint64, error) {
		if err := ctx.Err(); err != nil {
			return 0, httpapi.ErrUnavailable
		}
		// Apply the existing World publish gate, including local mute, before checking replacement text.
		// 检查替换正文前，复用现有世界发布权限（包括本地禁言）。
		if err := cfg.Check(ctx, send.VerifiedActor{Tenant: a.Tenant, Subject: a.Subject}, r, authorization.Publish); err != nil {
			return 0, httpapi.ErrDenied
		}
		if err := ctx.Err(); err != nil {
			return 0, httpapi.ErrUnavailable
		}
		if cfg.Send.CheckContent != nil && cfg.Send.CheckContent(ctx, body) != nil {
			return 0, httpapi.ErrDenied
		}
		revision, err := owner.Replace(ctx, a, r, id, expected, body)
		switch {
		case errors.Is(err, memory.ErrConflict):
			return 0, httpapi.ErrConflict
		case errors.Is(err, memory.ErrInvalid):
			return 0, httpapi.ErrInvalidRequest
		default:
			return revision, err
		}
	}, p.Route, cfg.Send.Timeout, cfg.Diagnostics)
	if err != nil {
		return nil, ErrConfig
	}
	return h, nil
}

// WorldHistoryEditHandler mounts only the explicit local overlay profile.
// WorldHistoryEditHandler 仅挂载显式启用的本地覆盖配置。
func (c *Chat) WorldHistoryEditHandler() http.Handler {
	if c == nil || c.worldHistoryEdit == nil {
		return nil
	}
	return c.localOnly(c.worldHistoryEdit, true)
}
