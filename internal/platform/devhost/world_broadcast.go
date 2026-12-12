package devhost

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/localchat"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/app/worldbroadcast"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

type worldBroadcastFixtureJSON struct {
	Quota int `json:"publicationsPerMinute"`
}

func (f fixture) configureWorldDirect(cfg *localchat.Config) {
	if f.worldDirectQuota == 0 {
		return
	}
	check := cfg.Check
	cfg.WorldDirect = &worldbroadcast.Config{
		Route: f.scope, PublicationsPerWindow: f.worldDirectQuota, Window: time.Minute,
		Timeout: cfg.Send.Timeout, Now: cfg.Send.Now, NewID: cfg.Send.NewID,
		Authorize: func(ctx context.Context, actor worldbroadcast.Actor, route channel.WorldChannelKey, action authorization.Action) error {
			return check(ctx, send.VerifiedActor{Tenant: actor.Tenant, Subject: actor.Subject}, route, action)
		},
		CheckContent: func(ctx context.Context, _ worldbroadcast.Actor, _ channel.WorldChannelKey, body string) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if strings.TrimSpace(body) == "" {
				return authorization.ErrDenied
			}
			return f.contentFilter.check(ctx, body)
		},
	}
}

type worldDirectHTTP struct{ service *worldbroadcast.Service }

func (a worldDirectHTTP) BroadcastWorld(ctx context.Context, actor httpapi.Actor, route channel.WorldChannelKey, body string) (message.ID, time.Duration, error) {
	id, err := a.service.Broadcast(ctx, worldbroadcast.Actor{Tenant: actor.Tenant, Subject: actor.Subject}, route, body)
	var rate worldbroadcast.RateLimited
	switch {
	case err == nil:
		return id, 0, nil
	case errors.As(err, &rate):
		return message.ID{}, rate.RetryAfter, httpapi.ErrRateLimited
	case errors.Is(err, worldbroadcast.ErrInvalid):
		return message.ID{}, 0, httpapi.ErrInvalidRequest
	case errors.Is(err, worldbroadcast.ErrDenied):
		return message.ID{}, 0, httpapi.ErrNotFound
	case errors.Is(err, worldbroadcast.ErrPublicationUnconfirmed):
		return message.ID{}, 0, httpapi.ErrPublicationUnconfirmed
	default:
		return message.ID{}, 0, httpapi.ErrUnavailable
	}
}

func (f fixture) newWorldDirectHTTP(chat *localchat.Chat, expires time.Time, cfg localchat.Config) (http.Handler, error) {
	if chat == nil || chat.WorldDirect() == nil {
		return nil, errRuntime
	}
	return httpapi.NewWorldBroadcastHandler(localPlayerHTTP{fixture: f, expires: expires}, worldDirectHTTP{chat.WorldDirect()}, cfg.Send.Timeout, cfg.Diagnostics)
}
