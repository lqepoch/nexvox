package devhost

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/localchat"
	"github.com/lqepoch/nexvox/internal/app/trade"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type tradeFixtureJSON struct {
	ManagerBearer string `json:"managerBearer"`
	ManagerActor  string `json:"managerActor"`
	Quota         int    `json:"publicationsPerMinute"`
}

type tradeFixture struct {
	managerDigest [sha256.Size]byte
	managerActor  string
	key           channel.RoutingKey
	quota         int
}

func loadTradeFixture(doc fixtureJSON, world channel.WorldChannelKey) (*tradeFixture, error) {
	in := doc.Trade
	if in == nil {
		return nil, nil
	}
	suffix, prefixed := strings.CutPrefix(in.ManagerBearer, syntheticTag)
	decoded, tokenErr := base64.RawURLEncoding.Strict().DecodeString(suffix)
	_, actorErr := message.ParseID(in.ManagerActor)
	scope, scoped := channel.NewWorldScope(world.Tenant(), world.World())
	key, keyed := channel.NewRoutingKey(channel.KindTrade, scope, world.Channel())
	if !prefixed || len(suffix) != 43 || tokenErr != nil || len(decoded) != 32 || strings.ContainsAny(suffix, "\r\n") ||
		in.ManagerBearer == doc.Bearer || actorErr != nil || in.ManagerActor == doc.Actor || !scoped || !keyed || in.Quota < 1 || in.Quota > 1000 {
		return nil, errFixture
	}
	return &tradeFixture{sha256.Sum256([]byte(in.ManagerBearer)), in.ManagerActor, key, in.Quota}, nil
}

func (f fixture) configureTrade(cfg *localchat.Config) {
	if f.trade == nil {
		return
	}
	cfg.Trade = &trade.Config{
		Scope: f.trade.key.Scope(), PlayerSubject: f.actor.Subject, ManagerSubject: f.trade.managerActor,
		AllowBroadcast: f.canSend, AllowSubscribe: f.canSubscribe,
		MaxDefinitions: 1, PublicationsPerWindow: f.trade.quota, Window: time.Minute, Timeout: cfg.Send.Timeout,
		Now: cfg.Send.Now, NewID: cfg.Send.NewID,
		CheckContent: func(ctx context.Context, _ trade.Player, _ channel.RoutingKey, body string) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Local mode has input admission, not a production moderation provider.
			// 本地模式只校验输入准入，不接入生产治理服务。
			if strings.TrimSpace(body) == "" {
				return trade.ErrDenied
			}
			return nil
		},
	}
}

func (f fixture) newTradeHTTP(chat *localchat.Chat, expires time.Time, timeout time.Duration, diagnostics httpapi.SendDiagnostics) (http.Handler, error) {
	if f.trade == nil || chat == nil || chat.Trade() == nil {
		return nil, errRuntime
	}
	edge := tradeHTTP{fixture: f, expires: expires, service: chat.Trade()}
	return httpapi.NewTradeHandler(edge, edge, edge, edge, timeout, diagnostics)
}

type tradeHTTP struct {
	fixture fixture
	expires time.Time
	service *trade.Service
}

func (h tradeHTTP) Authenticate(ctx context.Context, raw string) (httpapi.Actor, error) {
	digest := sha256.Sum256([]byte(raw))
	limit, bounded := ctx.Deadline()
	f := h.fixture
	if ctx.Err() != nil || !bounded || !h.expires.After(limit) || subtle.ConstantTimeCompare(digest[:], f.digest[:]) != 1 {
		return httpapi.Actor{}, httpapi.ErrUnauthenticated
	}
	return httpapi.Actor{Tenant: f.actor.Tenant, Subject: f.actor.Subject}, nil
}

func (h tradeHTTP) AuthenticateTradeManager(ctx context.Context, raw string) (httpapi.TradeManager, error) {
	digest := sha256.Sum256([]byte(raw))
	limit, bounded := ctx.Deadline()
	f := h.fixture.trade
	if f == nil || ctx.Err() != nil || !bounded || !h.expires.After(limit) || subtle.ConstantTimeCompare(digest[:], f.managerDigest[:]) != 1 {
		return httpapi.TradeManager{}, httpapi.ErrUnauthenticated
	}
	return httpapi.TradeManager{Tenant: f.key.Scope().Tenant(), Subject: f.managerActor}, nil
}

func (h tradeHTTP) BroadcastTrade(ctx context.Context, actor httpapi.Actor, key channel.RoutingKey, body string) (message.ID, time.Duration, error) {
	if key != h.fixture.trade.key || actor.Tenant != key.Scope().Tenant() {
		return message.ID{}, 0, httpapi.ErrNotFound
	}
	id, err := h.service.Broadcast(ctx, trade.Player{Scope: key.Scope(), Subject: actor.Subject, ExpiresAt: h.expires}, key, body)
	var rate trade.RateLimited
	if errors.As(err, &rate) {
		return message.ID{}, rate.RetryAfter, httpapi.ErrRateLimited
	}
	return id, 0, tradeFailure(err)
}

func (h tradeHTTP) CreateTrade(ctx context.Context, m httpapi.TradeManager, key channel.RoutingKey, expected uint64) (uint64, error) {
	if key != h.fixture.trade.key || m.Tenant != key.Scope().Tenant() {
		return 0, httpapi.ErrNotFound
	}
	def, err := h.service.Create(ctx, trade.Manager{Scope: key.Scope(), Subject: m.Subject, ExpiresAt: h.expires}, key, expected)
	return def.Revision(), tradeFailure(err)
}

func (h tradeHTTP) ArchiveTrade(ctx context.Context, m httpapi.TradeManager, key channel.RoutingKey, expected uint64) (uint64, error) {
	if key != h.fixture.trade.key || m.Tenant != key.Scope().Tenant() {
		return 0, httpapi.ErrNotFound
	}
	def, err := h.service.Archive(ctx, trade.Manager{Scope: key.Scope(), Subject: m.Subject, ExpiresAt: h.expires}, key, expected)
	return def.Revision(), tradeFailure(err)
}

func tradeFailure(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, trade.ErrDenied):
		return httpapi.ErrNotFound
	case errors.Is(err, trade.ErrInvalid):
		return httpapi.ErrInvalidRequest
	case errors.Is(err, trade.ErrConflict):
		return httpapi.ErrConflict
	case errors.Is(err, trade.ErrPublicationUnconfirmed):
		return httpapi.ErrPublicationUnconfirmed
	default:
		return httpapi.ErrUnavailable
	}
}
