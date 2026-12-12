// Package systemannouncement owns opt-in ordinary System announcements.
// systemannouncement 包负责选择启用的普通系统公告。
package systemannouncement

import (
	"context"
	"encoding/json"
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
	ErrDenied                 = errors.New("system announcement not authorized")
)

// RateLimited reports remaining time until the independent quota window resets.
// RateLimited 报告独立配额窗口重置前的剩余时间。
type RateLimited struct{ RetryAfter time.Duration }

func (RateLimited) Error() string { return "system announcement rate limit reached" }

// Writer and Viewer are distinct inputs constructed by trusted authenticators.
// Writer 与 Viewer 是由可信认证器构造的不同输入。
type Writer struct {
	Scope     channel.ChannelScope
	SenderID  string
	ExpiresAt time.Time
}
type Viewer struct {
	Scope     channel.ChannelScope
	Account   string
	ExpiresAt time.Time
}

// Publisher maps a trusted typed System route to a broker, not a delivery receipt.
// Publisher 将可信的类型化系统路由映射到消息代理，不提供送达回执。
type Publisher interface {
	PublishSystem(context.Context, channel.RoutingKey, []byte) error
}

// Config binds one independent service identity and one explicit viewer to an exact route.
// Config 将独立的服务身份和显式的观看者绑定到确切路由。
type Config struct {
	Route                 channel.RoutingKey
	SenderID              string
	ViewerAccount         string
	PublicationsPerWindow int
	Window, Timeout       time.Duration
	Now                   func() time.Time // Trusted and nonblocking; 可信且非阻塞。
	NewID                 func(context.Context) (message.ID, error)
	CheckContent          func(context.Context, Writer, channel.RoutingKey, string) error
}

// Service owns local authorization and quotas for ordinary volatile System messages.
// Service 管理普通易失系统消息的本地授权与配额。
type Service struct {
	cfg              Config
	publisher        Publisher
	mu               sync.Mutex
	observed, opened time.Time
	used             int
}

// New constructs an exact local authority without starting background work.
// New 构建确切的本地权限边界，不启动后台任务。
func New(cfg Config, publisher Publisher) (*Service, error) {
	if !cfg.Route.Valid() || cfg.Route.Kind() != channel.KindSystem || !validID(cfg.SenderID) ||
		(cfg.ViewerAccount != "" && !validID(cfg.ViewerAccount)) || cfg.SenderID == cfg.ViewerAccount || cfg.PublicationsPerWindow <= 0 ||
		cfg.PublicationsPerWindow > 1000 || cfg.Window < time.Millisecond || cfg.Window > time.Hour ||
		cfg.Timeout <= 0 || cfg.Timeout > 5*time.Second || cfg.Now == nil || cfg.NewID == nil ||
		cfg.CheckContent == nil || publisher == nil {
		return nil, ErrInvalid
	}
	return &Service{cfg: cfg, publisher: publisher}, nil
}

func validID(raw string) bool { _, err := message.ParseID(raw); return err == nil }

func expired(ctx context.Context) bool {
	limit, ok := ctx.Deadline()
	return !ok || ctx.Err() != nil || !time.Now().Before(limit)
}

func (s *Service) observeLocked(ctx context.Context) (time.Time, error) {
	if expired(ctx) {
		return time.Time{}, ErrUnavailable
	}
	now := s.cfg.Now()
	if now.IsZero() || now.Before(s.observed) {
		return time.Time{}, ErrUnavailable
	}
	s.observed = now
	if expired(ctx) {
		return time.Time{}, ErrUnavailable
	}
	return now, nil
}

func (s *Service) admit(ctx context.Context, actor Writer, route channel.RoutingKey, encodedAt time.Time) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.observeLocked(ctx)
	if err != nil || now.Before(encodedAt) {
		return time.Time{}, ErrUnavailable
	}
	if route != s.cfg.Route || actor.Scope != route.Scope() || actor.SenderID != s.cfg.SenderID || !actor.ExpiresAt.After(now) {
		return time.Time{}, ErrDenied
	}
	if !encodedAt.IsZero() {
		if s.opened.IsZero() || now.Sub(s.opened) >= s.cfg.Window {
			s.opened, s.used = now, 0
		}
		if s.used >= s.cfg.PublicationsPerWindow {
			return time.Time{}, RateLimited{RetryAfter: s.cfg.Window - now.Sub(s.opened)}
		}
		s.used++
	}
	return now, nil
}

// AuthorizeSubscribe grants fresh admission only, not access to history or recovery.
// AuthorizeSubscribe 仅授予新的订阅准入，不授予历史或恢复权限。
func (s *Service) AuthorizeSubscribe(ctx context.Context, viewer Viewer, route channel.RoutingKey) error {
	if s == nil || s.publisher == nil || ctx == nil || ctx.Err() != nil {
		return ErrUnavailable
	}
	op, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.observeLocked(op)
	if err != nil {
		return err
	}
	if route != s.cfg.Route || viewer.Scope != route.Scope() || s.cfg.ViewerAccount == "" || viewer.Account != s.cfg.ViewerAccount || !viewer.ExpiresAt.After(now) {
		return ErrDenied
	}
	return nil
}

// Announce publishes once. Success means only timely broker confirmation, not persistence or delivery.
// Announce 只调用一次发布；成功仅表示代理及时确认，不表示持久化或送达。
func (s *Service) Announce(ctx context.Context, actor Writer, route channel.RoutingKey, body string) (message.ID, error) {
	if s == nil || s.publisher == nil {
		return message.ID{}, ErrUnavailable
	}
	return publication.RunDirect(ctx, body, publication.DirectConfig{Timeout: s.cfg.Timeout, Now: s.cfg.Now, NewID: s.cfg.NewID}, publication.DirectHooks{
		Preflight: func(op context.Context) (time.Time, error) { return s.admit(op, actor, route, time.Time{}) },
		CheckContent: func(op context.Context) error {
			err := s.cfg.CheckContent(op, actor, route, body)
			switch {
			case err == nil:
				return nil
			case errors.Is(err, ErrDenied), errors.Is(err, authorization.ErrDenied):
				return ErrDenied
			default:
				return ErrUnavailable
			}
		},
		Encode: s.encode,
		Admit: func(op context.Context, encodedAt time.Time) error {
			_, err := s.admit(op, actor, route, encodedAt)
			return err
		},
		Publish: func(op context.Context, payload []byte) error { return s.publisher.PublishSystem(op, route, payload) },
	})
}

type frame struct {
	ProtocolVersion int       `json:"protocol_version"`
	MessageType     string    `json:"message_type"`
	SenderKind      string    `json:"sender_kind"`
	SenderID        string    `json:"sender_id"`
	TenantID        string    `json:"tenant_id"`
	WorldID         string    `json:"world_id"`
	ChannelKind     string    `json:"channel_kind"`
	ChannelID       string    `json:"channel_id"`
	MessageID       string    `json:"message_id"`
	Body            string    `json:"body"`
	AcceptedAt      time.Time `json:"accepted_at"`
}

func (s *Service) encode(m message.Envelope) ([]byte, error) {
	route := s.cfg.Route
	return json.Marshal(frame{
		ProtocolVersion: 2, MessageType: "system_announcement", SenderKind: "service", SenderID: s.cfg.SenderID,
		TenantID: route.Scope().Tenant().String(), WorldID: route.Scope().World().String(), ChannelKind: "system",
		ChannelID: route.ID().String(), MessageID: m.ID().String(), Body: m.Body(), AcceptedAt: m.AcceptedAt().UTC(),
	})
}
