package devhost

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/message"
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
	if v := f.worldHistoryViewer; v != nil {
		actor.Subject = v.actor.Subject
		cfg.WorldHistory.ViewerVerify = func(ctx context.Context, token string) (localchat.Identity, error) {
			hash := sha256.Sum256([]byte(token))
			if ctx.Err() != nil || !time.Now().Before(expires) || subtle.ConstantTimeCompare(hash[:], v.digest[:]) != 1 {
				return localchat.Identity{}, httpapi.ErrUnauthenticated
			}
			return localchat.Identity{Actor: v.actor, ExpiresAt: expires}, nil
		}
	}
	if f.allowWorldBookmark {
		cfg.WorldHistory.Bookmark = &memory.WorldBookmarkGrant{Route: f.scope, Actor: actor, Expires: expires, CommitOrder: f.worldBookmarkCommitOrder}
	} else {
		cfg.WorldHistory.Authorize = worldHistoryGrant{route: f.scope, actor: actor, expires: expires}
	}
	if f.allowWorldHistoryEdit {
		cfg.WorldHistory.Edit = &memory.WorldBookmarkGrant{
			Route: f.scope, Actor: history.Actor{Tenant: f.actor.Tenant, Subject: f.actor.Subject}, Expires: expires,
		}
	}
	if f.allowWorldHistoryHide {
		cfg.WorldHistory.Hide = &memory.WorldHistoryHideGrant{
			Route: f.scope, Actor: history.Actor{Tenant: f.actor.Tenant, Subject: f.actor.Subject}, Expires: expires,
		}
	}

}

type worldHistoryViewerJSON struct {
	Bearer string `json:"bearer"`
	Actor  string `json:"actor"`
}

type worldHistoryViewer struct {
	digest [sha256.Size]byte
	actor  send.VerifiedActor
}

func loadWorldHistoryViewer(doc fixtureJSON, tenant channel.TenantID) (*worldHistoryViewer, error) {
	v := doc.WorldHistoryViewer
	if v == nil {
		return nil, nil
	}
	digest, ok := localCredentialDigest(v.Bearer)
	_, err := message.ParseID(v.Actor)
	if !ok || err != nil || !doc.AllowSend || !doc.AllowWorldHistory || !doc.AllowWorldBookmark {
		return nil, errFixture
	}
	return &worldHistoryViewer{digest: digest, actor: send.VerifiedActor{Tenant: tenant, Subject: v.Actor}}, nil
}
