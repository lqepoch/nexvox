// Package trade implements bounded Class A Trade operations.
// trade 包实现有界的 A 级交易频道操作。
package trade

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/lqepoch/nexvox/internal/app/publication"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const maxDefinitions = 64
const maxPublicationsPerWindow = 1000

var (
	ErrInvalid     = errors.New("invalid trade request")
	ErrDenied      = errors.New("trade action not authorized")
	ErrConflict    = errors.New("trade definition revision conflict")
	ErrUnavailable = errors.New("trade operation unavailable")

	// ErrPublicationUnconfirmed never permits an automatic retry.
	// ErrPublicationUnconfirmed 不允许自动重试。
	ErrPublicationUnconfirmed = errors.New("trade publication unconfirmed")
)

// RateLimited includes the remaining duration of the current quota window.
// RateLimited 包含当前配额窗口的剩余时间。
type RateLimited struct{ RetryAfter time.Duration }

func (RateLimited) Error() string { return "trade rate limit reached" }

// Player and Manager are distinct inputs from trusted, separate authenticators.
// Player 和 Manager 是两个可信且相互独立的认证器的不同输入类型。
// Their fields are never read from a request body.
// 这些字段从不从请求正文中读取。
type Player struct {
	Scope     channel.ChannelScope
	Subject   string
	ExpiresAt time.Time
}

type Manager struct {
	Scope     channel.ChannelScope
	Subject   string
	ExpiresAt time.Time
}

// Publisher is the trusted broker edge; it does not grant authorization.
// Publisher 是可信的消息代理边界，不授予权限。
type Publisher interface {
	PublishTrade(context.Context, channel.RoutingKey, []byte) error
}

// Config intentionally bounds this first service to one approved world and player.
// Config 有意将第一版服务限制在一个已批准的世界与玩家内。
type Config struct {
	// V2Route selects one exact local Trade route with verified account provenance.
	// V2Route 选择一个包含已验证账户来源的确切本地交易频道。
	V2Route        channel.RoutingKey
	Scope          channel.ChannelScope
	PlayerSubject  string
	ManagerSubject string
	AllowBroadcast bool
	AllowSubscribe bool
	// AllowHistory independently enables current authorization for short Trade history.
	// AllowHistory 独立启用短期交易频道历史的当前授权。
	AllowHistory          bool
	MaxDefinitions        int
	PublicationsPerWindow int
	Window                time.Duration
	Timeout               time.Duration

	// Now is the trusted, nonblocking local clock used for expiry and quota.
	// Now 是用于有效期和配额的可信且非阻塞的本地时钟。
	Now   func() time.Time
	NewID func(context.Context) (message.ID, error)
	// CheckContent includes required moderation and content policy; nil is invalid.
	// CheckContent 包含必要的治理和内容策略；不可为空。
	CheckContent func(context.Context, Player, channel.RoutingKey, string) error
}

type action uint8

const (
	subscribe action = iota + 1
	broadcast
	history
)

// Service owns local definition state and an independent Trade quota, not an outbox.
// Service 管理本地频道定义及独立的交易配额，不管理发件箱。
type Service struct {
	cfg       Config
	publisher Publisher

	mu           sync.Mutex
	definitions  map[channel.RoutingKey]channel.ChannelDefinition
	windowOpened time.Time
	lastObserved time.Time
	used         int
}

// New builds a bounded Trade authority without starting any background process.
// New 构造有界交易频道权限服务，不启动任何后台进程。
func New(cfg Config, publisher Publisher) (*Service, error) {
	if !cfg.Scope.Valid() || !validSubject(cfg.PlayerSubject) || !validSubject(cfg.ManagerSubject) ||
		cfg.PlayerSubject == cfg.ManagerSubject || (!cfg.AllowBroadcast && !cfg.AllowSubscribe) ||
		cfg.MaxDefinitions <= 0 || cfg.MaxDefinitions > maxDefinitions ||
		cfg.PublicationsPerWindow <= 0 || cfg.PublicationsPerWindow > maxPublicationsPerWindow ||
		cfg.Window < time.Millisecond || cfg.Window > time.Hour ||
		cfg.Timeout <= 0 || cfg.Timeout > 5*time.Second ||
		cfg.Now == nil || cfg.NewID == nil || cfg.CheckContent == nil || publisher == nil {
		return nil, ErrInvalid
	}
	if cfg.V2Route != (channel.RoutingKey{}) && (!cfg.V2Route.Valid() || cfg.V2Route.Kind() != channel.KindTrade ||
		cfg.V2Route.Scope() != cfg.Scope || cfg.AllowHistory || !cfg.AllowBroadcast || !cfg.AllowSubscribe) {
		return nil, ErrInvalid
	}
	return &Service{cfg: cfg, publisher: publisher, definitions: make(map[channel.RoutingKey]channel.ChannelDefinition)}, nil
}

func validSubject(subject string) bool {
	// Reuse the established opaque identifier grammar.
	// 复用既有的不透明标识格式。
	_, err := message.ParseID(subject)
	return err == nil
}

func (s *Service) operationContext(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if s == nil || s.publisher == nil || ctx == nil || ctx.Err() != nil {
		return nil, nil, ErrUnavailable
	}
	op, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
	return op, cancel, nil
}

func expired(ctx context.Context) bool {
	limit, ok := ctx.Deadline()
	return !ok || ctx.Err() != nil || !time.Now().Before(limit)
}

func (s *Service) exactKey(key channel.RoutingKey) bool {
	return key.Valid() && key.Kind() == channel.KindTrade && key.Scope() == s.cfg.Scope &&
		(s.cfg.V2Route == (channel.RoutingKey{}) || s.cfg.V2Route == key)
}

func (s *Service) authorizedManager(actor Manager, key channel.RoutingKey, now time.Time) bool {
	return s.exactKey(key) && actor.Scope == s.cfg.Scope && actor.Subject == s.cfg.ManagerSubject &&
		!now.IsZero() && actor.ExpiresAt.After(now)
}

// Create reserves a previously unused definition at revision 1.
// Create 将从未使用的频道定义保留在版本 1。
func (s *Service) Create(ctx context.Context, actor Manager, key channel.RoutingKey, expected uint64) (channel.ChannelDefinition, error) {
	return s.change(ctx, actor, key, expected, false)
}

// Archive is an exact revision CAS. Archived keys retain their reserved identity.
// Archive 使用确切版本作 CAS；归档后的频道键仍保留原身份。
func (s *Service) Archive(ctx context.Context, actor Manager, key channel.RoutingKey, expected uint64) (channel.ChannelDefinition, error) {
	return s.change(ctx, actor, key, expected, true)
}

func (s *Service) change(ctx context.Context, actor Manager, key channel.RoutingKey, expected uint64, archive bool) (channel.ChannelDefinition, error) {
	op, cancel, err := s.operationContext(ctx)
	if err != nil {
		return channel.ChannelDefinition{}, err
	}
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	now, ok := s.observeLocked()
	if !ok || expired(op) {
		return channel.ChannelDefinition{}, ErrUnavailable
	}
	if !s.authorizedManager(actor, key, now) {
		return channel.ChannelDefinition{}, ErrDenied
	}
	old, exists := s.definitions[key]
	revision, state := uint64(1), channel.ChannelActive
	if archive {
		if !exists {
			return channel.ChannelDefinition{}, ErrDenied
		}
		if old.Lifecycle() != channel.ChannelActive || old.Revision() != expected {
			return channel.ChannelDefinition{}, ErrConflict
		}
		revision, state = old.Revision()+1, channel.ChannelArchived
	} else {
		if exists || expected != 0 {
			return channel.ChannelDefinition{}, ErrConflict
		}
		if len(s.definitions) >= s.cfg.MaxDefinitions {
			return channel.ChannelDefinition{}, ErrUnavailable
		}
	}
	next, ok := channel.NewChannelDefinition(key, revision, state)
	if !ok {
		return channel.ChannelDefinition{}, ErrUnavailable
	}
	s.definitions[key] = next
	return next, nil
}

// observeLocked rejects backward clock observations before validating expiry or quota.
// observeLocked 在验证凭证有效期和配额前拒绝时钟倒退。
func (s *Service) observeLocked() (time.Time, bool) {
	now := s.cfg.Now()
	if now.IsZero() || now.Before(s.lastObserved) {
		return time.Time{}, false
	}
	s.lastObserved = now
	return now, true
}

func (s *Service) authorizeLocked(op context.Context, actor Player, key channel.RoutingKey, action action, now time.Time) (channel.ChannelDefinition, error) {
	if expired(op) || now.IsZero() {
		return channel.ChannelDefinition{}, ErrUnavailable
	}
	if !s.exactKey(key) || actor.Scope != s.cfg.Scope || actor.Subject != s.cfg.PlayerSubject || !actor.ExpiresAt.After(now) {
		return channel.ChannelDefinition{}, ErrDenied
	}
	switch action {
	case subscribe:
		if !s.cfg.AllowSubscribe {
			return channel.ChannelDefinition{}, ErrDenied
		}
	case broadcast:
		if !s.cfg.AllowBroadcast {
			return channel.ChannelDefinition{}, ErrDenied
		}
	case history:
		if !s.cfg.AllowHistory {
			return channel.ChannelDefinition{}, ErrDenied
		}
	default:
		return channel.ChannelDefinition{}, ErrDenied
	}
	def, exists := s.definitions[key]
	if !exists || def.Key() != key || def.Revision() == 0 || def.Lifecycle() != channel.ChannelActive {
		return channel.ChannelDefinition{}, ErrDenied
	}
	return def, nil
}

// AuthorizeSubscribe checks current definitions for fresh admission only.
// AuthorizeSubscribe 仅针对新的订阅准入检查当前定义。
func (s *Service) AuthorizeSubscribe(ctx context.Context, actor Player, key channel.RoutingKey) error {
	op, cancel, err := s.operationContext(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	now, _ := s.observeLocked()
	_, err = s.authorizeLocked(op, actor, key, subscribe, now)
	return err
}

// Broadcast performs one Class A publication. Success witnesses only a timely
// positive broker result; it never means persistence, delivery or replay.
// Broadcast 执行一次 A 级发布。成功仅证明消息代理在时限内确认发布，不表示持久化、送达或重放。
func (s *Service) Broadcast(ctx context.Context, actor Player, key channel.RoutingKey, body string) (message.ID, error) {
	if s == nil || s.publisher == nil {
		return message.ID{}, ErrUnavailable
	}
	var definition channel.ChannelDefinition
	var encode func(message.Envelope) ([]byte, error)
	if s.cfg.V2Route != (channel.RoutingKey{}) {
		encode = func(envelope message.Envelope) ([]byte, error) {
			return publication.EncodeTradePlayerV2(key, actor.Subject, envelope)
		}
	}
	id, err := publication.RunDirect(ctx, body, publication.DirectConfig{Timeout: s.cfg.Timeout, Now: s.cfg.Now, NewID: s.cfg.NewID}, publication.DirectHooks{
		Preflight: func(op context.Context) (time.Time, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			now, _ := s.observeLocked()
			var err error
			definition, err = s.authorizeLocked(op, actor, key, broadcast, now)
			return now, err
		},
		CheckContent: func(op context.Context) error {
			err := s.cfg.CheckContent(op, actor, key, body)
			if errors.Is(err, ErrDenied) {
				return ErrDenied
			}
			if err != nil {
				return ErrUnavailable
			}
			return nil
		},
		Encode: encode,
		Admit: func(op context.Context, encodedAt time.Time) error {
			return s.admitAndCharge(op, actor, definition, encodedAt)
		},
		Publish: func(op context.Context, payload []byte) error {
			return s.publisher.PublishTrade(op, key, payload)
		},
	})
	switch err {
	case publication.ErrDirectInvalid:
		return message.ID{}, ErrInvalid
	case publication.ErrDirectUnavailable:
		return message.ID{}, ErrUnavailable
	case publication.ErrDirectUnconfirmed:
		return message.ID{}, ErrPublicationUnconfirmed
	default:
		return id, err
	}
}

// Archive linearizes against admission, not against the subsequent broker call.
// 归档与准入有确定顺序，但不能阻止已准入的发布随后调用代理。
func (s *Service) admitAndCharge(op context.Context, actor Player, expected channel.ChannelDefinition, encodedAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, _ := s.observeLocked()
	if now.Before(encodedAt) {
		return ErrUnavailable
	}
	current, err := s.authorizeLocked(op, actor, expected.Key(), broadcast, now)
	if err != nil {
		return err
	}
	if current != expected {
		return ErrDenied
	}
	if s.windowOpened.IsZero() || now.Sub(s.windowOpened) >= s.cfg.Window {
		s.windowOpened, s.used = now, 0
	}
	if s.used >= s.cfg.PublicationsPerWindow {
		return RateLimited{RetryAfter: s.cfg.Window - now.Sub(s.windowOpened)}
	}
	s.used++
	return nil
}
