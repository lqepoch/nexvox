// Package worldbroadcast owns the opt-in direct World publication path.
// worldbroadcast 包拥有选择启用的世界频道直接发布路径。
package worldbroadcast

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/lqepoch/nexvox/internal/app/publication"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

var (
	ErrInvalid                = publication.ErrDirectInvalid
	ErrUnavailable            = publication.ErrDirectUnavailable
	ErrPublicationUnconfirmed = publication.ErrDirectUnconfirmed
	ErrDenied                 = errors.New("world broadcast denied")
)

type RateLimited struct{ RetryAfter time.Duration }

func (RateLimited) Error() string { return "world direct broadcast rate limit reached" }

// Actor comes only from the runtime's verified player identity.
// Actor 仅来自运行环境已验证的玩家身份。
type Actor struct {
	Tenant  channel.TenantID
	Subject string
}

type Publisher interface {
	Publish(context.Context, channel.WorldChannelKey, []byte) error
}

type Config struct {
	Route                 channel.WorldChannelKey
	PublicationsPerWindow int
	Window                time.Duration
	Timeout               time.Duration
	Now                   func() time.Time
	NewID                 func(context.Context) (message.ID, error)
	Authorize             func(context.Context, Actor, channel.WorldChannelKey, authorization.Action) error
	CheckContent          func(context.Context, Actor, channel.WorldChannelKey, string) error
}

// Service's quota applies only to direct requests; it does not budget legacy
// idempotent sends or other channel kinds.
// Service 的配额仅用于直接发布，不限制旧版幂等发送或其他频道类型。
type Service struct {
	cfg          Config
	publisher    Publisher
	mu           sync.Mutex
	observed     time.Time
	windowOpened time.Time
	used         int
}

func New(cfg Config, publisher Publisher) (*Service, error) {
	if !cfg.Route.Valid() || cfg.PublicationsPerWindow <= 0 || cfg.PublicationsPerWindow > 1000 ||
		cfg.Window < time.Millisecond || cfg.Window > time.Hour || cfg.Timeout <= 0 || cfg.Timeout > 5*time.Second ||
		cfg.Now == nil || cfg.NewID == nil || cfg.Authorize == nil || cfg.CheckContent == nil || publisher == nil {
		return nil, ErrInvalid
	}
	return &Service{cfg: cfg, publisher: publisher}, nil
}

func classify(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, authorization.ErrDenied), errors.Is(err, ErrDenied):
		return ErrDenied
	default:
		return ErrUnavailable
	}
}

func (s *Service) authorize(ctx context.Context, actor Actor, route channel.WorldChannelKey) error {
	if !route.Valid() || route != s.cfg.Route || actor.Tenant != route.Tenant() {
		return ErrDenied
	}
	if _, err := message.ParseID(actor.Subject); err != nil {
		return ErrDenied
	}
	if contextExpired(ctx) {
		return ErrUnavailable
	}
	err := s.cfg.Authorize(ctx, actor, route, authorization.Publish)
	if contextExpired(ctx) {
		return ErrUnavailable
	}
	return classify(err)
}

func contextExpired(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	return !ok || ctx.Err() != nil || !time.Now().Before(deadline)
}

func (s *Service) Broadcast(ctx context.Context, actor Actor, route channel.WorldChannelKey, body string) (message.ID, error) {
	if s == nil || s.publisher == nil {
		return message.ID{}, ErrUnavailable
	}
	return publication.RunDirect(ctx, body, publication.DirectConfig{Timeout: s.cfg.Timeout, Now: s.cfg.Now, NewID: s.cfg.NewID}, publication.DirectHooks{
		Preflight: func(op context.Context) (time.Time, error) {
			if err := s.authorize(op, actor, route); err != nil {
				return time.Time{}, err
			}
			now := s.cfg.Now()
			if now.IsZero() {
				return time.Time{}, ErrUnavailable
			}
			return now, nil
		},
		CheckContent: func(op context.Context) error {
			return classify(s.cfg.CheckContent(op, actor, route, body))
		},
		Admit: func(op context.Context, encodedAt time.Time) error {
			if err := s.authorize(op, actor, route); err != nil {
				return err
			}
			return s.charge(op, encodedAt)
		},
		Publish: func(op context.Context, payload []byte) error {
			return s.publisher.Publish(op, route, payload)
		},
	})
}

func (s *Service) charge(ctx context.Context, encodedAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.cfg.Now()
	if now.IsZero() || now.Before(encodedAt) || now.Before(s.observed) || contextExpired(ctx) {
		return ErrUnavailable
	}
	s.observed = now
	if s.windowOpened.IsZero() || now.Sub(s.windowOpened) >= s.cfg.Window {
		s.windowOpened, s.used = now, 0
	}
	if s.used >= s.cfg.PublicationsPerWindow {
		return RateLimited{RetryAfter: s.cfg.Window - now.Sub(s.windowOpened)}
	}
	s.used++
	return nil
}
