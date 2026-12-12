package devhost

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"strings"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/localchat"
	"github.com/lqepoch/nexvox/internal/app/systemannouncement"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type systemFixtureJSON struct {
	WriterBearer string `json:"writerBearer"`
	WriterID     string `json:"writerId"`
	AllowView    bool   `json:"allowView"`
	Quota        int    `json:"publicationsPerMinute"`
}

type systemFixture struct {
	digest    [sha256.Size]byte
	writer    string
	allowView bool
	quota     int
	route     channel.RoutingKey
}

func loadSystemFixture(doc fixtureJSON, world channel.WorldChannelKey) (*systemFixture, error) {
	x := doc.System
	if x == nil {
		return nil, nil
	}
	digest, valid := localCredentialDigest(x.WriterBearer)
	_, parseErr := message.ParseID(x.WriterID)
	scope, scoped := channel.NewWorldScope(world.Tenant(), world.World())
	route, routed := channel.NewRoutingKey(channel.KindSystem, scope, world.Channel())
	if !valid || parseErr != nil || !scoped || !routed || x.Quota < 1 || x.Quota > 1000 {
		return nil, errFixture
	}
	sameRole := func(token, id string) bool {
		return token == x.WriterBearer || id == x.WriterID
	}
	if sameRole(doc.Bearer, doc.Actor) ||
		doc.Trade != nil && sameRole(doc.Trade.ManagerBearer, doc.Trade.ManagerActor) ||
		doc.Alliance != nil && sameRole(doc.Alliance.WriterBearer, doc.Alliance.ServerID) ||
		doc.Guild != nil && sameRole(doc.Guild.WriterBearer, doc.Guild.ServerID) ||
		doc.Party != nil && sameRole(doc.Party.WriterBearer, doc.Party.ServerID) ||
		doc.Raid != nil && sameRole(doc.Raid.WriterBearer, doc.Raid.ServerID) ||
		doc.Map != nil && sameRole(doc.Map.WriterBearer, doc.Map.ServerID) ||
		doc.Proximity != nil && sameRole(doc.Proximity.WriterBearer, doc.Proximity.ServerID) ||
		doc.WorldMute != nil && sameRole(doc.WorldMute.OperatorBearer, doc.WorldMute.OperatorActor) ||
		doc.OwnBlocks != nil && sameRole(doc.OwnBlocks.PeerBearer, doc.OwnBlocks.PeerID) {
		return nil, errFixture
	}
	return &systemFixture{digest, x.WriterID, x.AllowView, x.Quota, route}, nil
}

func (f fixture) configureSystem(cfg *localchat.Config) {
	s := f.system
	if s == nil {
		return
	}
	viewer := ""
	if s.allowView {
		viewer = f.actor.Subject
	}
	cfg.System = &systemannouncement.Config{
		Route: s.route, SenderID: s.writer, ViewerAccount: viewer,
		PublicationsPerWindow: s.quota, Window: time.Minute, Timeout: cfg.Send.Timeout,
		Now: cfg.Send.Now, NewID: cfg.Send.NewID,
		CheckContent: func(ctx context.Context, _ systemannouncement.Writer, _ channel.RoutingKey, body string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if strings.TrimSpace(body) == "" {
				return systemannouncement.ErrDenied
			}
			return nil
		},
	}
}

type systemHTTP struct {
	fixture *systemFixture
	expires time.Time
	owner   *systemannouncement.Service
}

func (h systemHTTP) Authenticate(ctx context.Context, raw string) (httpapi.Actor, error) {
	deadline, bounded := ctx.Deadline()
	digest := sha256.Sum256([]byte(raw))
	if h.fixture == nil || ctx.Err() != nil || !bounded || !h.expires.After(deadline) ||
		subtle.ConstantTimeCompare(digest[:], h.fixture.digest[:]) != 1 {
		return httpapi.Actor{}, httpapi.ErrUnauthenticated
	}
	return httpapi.Actor{Tenant: h.fixture.route.Scope().Tenant(), Subject: h.fixture.writer}, nil
}

func (h systemHTTP) AnnounceSystem(ctx context.Context, a httpapi.Actor, route channel.RoutingKey, body string) (message.ID, time.Duration, error) {
	if route != h.fixture.route || a.Tenant != route.Scope().Tenant() {
		return message.ID{}, 0, httpapi.ErrNotFound
	}
	id, err := h.owner.Announce(ctx, systemannouncement.Writer{Scope: route.Scope(), SenderID: a.Subject, ExpiresAt: h.expires}, route, body)
	var limit systemannouncement.RateLimited
	switch {
	case err == nil:
		return id, 0, nil
	case errors.As(err, &limit):
		return message.ID{}, limit.RetryAfter, httpapi.ErrRateLimited
	case errors.Is(err, systemannouncement.ErrDenied):
		return message.ID{}, 0, httpapi.ErrNotFound
	case errors.Is(err, systemannouncement.ErrInvalid):
		return message.ID{}, 0, httpapi.ErrInvalidRequest
	case errors.Is(err, systemannouncement.ErrPublicationUnconfirmed):
		return message.ID{}, 0, httpapi.ErrPublicationUnconfirmed
	default:
		return message.ID{}, 0, httpapi.ErrUnavailable
	}
}
