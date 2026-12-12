// Package locationassignment owns bounded local fresh location admission.
// locationassignment 包负责有界的本地位置频道新订阅准入。
package locationassignment

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

var (
	ErrInvalid     = errors.New("invalid location assignment")
	ErrDenied      = errors.New("location assignment not authorized")
	ErrConflict    = errors.New("location assignment revision or command conflict")
	ErrUnavailable = errors.New("location assignment unavailable")
)

const maxDestinations = 64
const maxReceipts = 128

// Authority binds a configured game writer to the allowed destinations of one kind.
// Authority 将配置中的游戏写入方绑定到一种类型的允许目的地。
type Authority struct {
	ServerID     string
	Epoch        uint64
	Destinations []channel.RoutingKey
}

// Config binds one verified account and character in one local tenant/world.
// Config 在单一本地租户和世界中绑定已认证的账户与角色。
type Config struct {
	Scope       channel.ChannelScope
	Account     string
	Character   message.ID
	Map         Authority
	Proximity   Authority
	MaxReceipts int
	Timeout     time.Duration
	Now         func() time.Time // Trusted and nonblocking; 可信且非阻塞。
}

// Writer is trusted authenticated input and is never constructed from a request body.
// Writer 是可信的认证输入，绝不从请求正文构造。
type Writer struct {
	Kind      channel.ChannelKind
	ServerID  string
	Scope     channel.ChannelScope
	Epoch     uint64
	ExpiresAt time.Time
}

// Player represents an authenticated account; it cannot assert a character or assignment.
// Player 表示已认证账户；它不能声明角色或分配关系。
type Player struct {
	Scope     channel.ChannelScope
	Account   string
	ExpiresAt time.Time
}

// Delta changes one slot. A zero Destination explicitly clears the current assignment.
// Delta 更改一个分配槽；零值 Destination 明确清除当前分配。
type Delta struct {
	Kind             channel.ChannelKind
	Character        message.ID
	CommandID        message.ID
	ExpectedRevision uint64
	Destination      channel.RoutingKey
}

type receipt struct {
	delta    Delta
	revision uint64
}

type slot struct {
	serverID string
	epoch    uint64
	allowed  map[channel.RoutingKey]struct{}
	current  channel.RoutingKey
	revision uint64
	receipts map[message.ID]receipt
}

// Service owns both independent slots; authorization linearizes with updates, not socket writes.
// Service 持有两个独立分配槽；授权与更新有确定顺序，但不与网络写入建立原子关系。
type Service struct {
	scope       channel.ChannelScope
	account     string
	character   message.ID
	maxReceipts int
	timeout     time.Duration
	now         func() time.Time

	mu            sync.Mutex
	last          time.Time
	mapSlot       *slot
	proximitySlot *slot
}

// New validates and copies at least one configured authority without granting an initial assignment.
// New 验证并复制至少一个配置的权限方，但不会授予初始分配。
func New(cfg Config) (*Service, error) {
	if !cfg.Scope.Valid() || !validSubject(cfg.Account) || cfg.Character == (message.ID{}) ||
		cfg.Map.ServerID == cfg.Account || cfg.Proximity.ServerID == cfg.Account ||
		cfg.MaxReceipts <= 0 || cfg.MaxReceipts > maxReceipts ||
		cfg.Timeout <= 0 || cfg.Timeout > 5*time.Second || cfg.Now == nil {
		return nil, ErrInvalid
	}
	m, ok := newSlot(cfg.Scope, channel.KindMap, cfg.Map)
	p, valid := newSlot(cfg.Scope, channel.KindProximity, cfg.Proximity)
	if !ok || !valid || (m == nil && p == nil) || (m != nil && p != nil && m.serverID == p.serverID) {
		return nil, ErrInvalid
	}
	return &Service{scope: cfg.Scope, account: cfg.Account, character: cfg.Character,
		maxReceipts: cfg.MaxReceipts, timeout: cfg.Timeout, now: cfg.Now, mapSlot: m, proximitySlot: p}, nil
}

func newSlot(scope channel.ChannelScope, kind channel.ChannelKind, auth Authority) (*slot, bool) {
	if auth.ServerID == "" && auth.Epoch == 0 && auth.Destinations == nil {
		return nil, true
	}
	if !validSubject(auth.ServerID) || auth.Epoch == 0 || len(auth.Destinations) == 0 || len(auth.Destinations) > maxDestinations {
		return nil, false
	}
	allowed := make(map[channel.RoutingKey]struct{}, len(auth.Destinations))
	for _, key := range auth.Destinations {
		if _, dup := allowed[key]; dup || !key.Valid() || key.Kind() != kind || key.Scope() != scope {
			return nil, false
		}
		allowed[key] = struct{}{}
	}
	return &slot{serverID: auth.ServerID, epoch: auth.Epoch, allowed: allowed, receipts: make(map[message.ID]receipt)}, true
}

func validSubject(raw string) bool { _, err := message.ParseID(raw); return err == nil }

func (s *Service) slot(kind channel.ChannelKind) *slot {
	switch kind {
	case channel.KindMap:
		return s.mapSlot
	case channel.KindProximity:
		return s.proximitySlot
	default:
		return nil
	}
}

func (s *Service) operation(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if s == nil || s.now == nil || ctx == nil || ctx.Err() != nil {
		return nil, nil, ErrUnavailable
	}
	op, cancel := context.WithTimeout(ctx, s.timeout)
	return op, cancel, nil
}

func timely(op context.Context) bool {
	deadline, ok := op.Deadline()
	return ok && op.Err() == nil && time.Now().Before(deadline)
}

func (s *Service) observeLocked(op context.Context) (time.Time, bool) {
	if !timely(op) {
		return time.Time{}, false
	}
	now := s.now()
	if now.IsZero() || now.Before(s.last) {
		return time.Time{}, false
	}
	s.last = now
	return now, timely(op)
}

// Apply atomically updates one slot with an exact revision or returns an original authorized receipt.
// Apply 按确切版本原子更新单一分配槽，或返回经过当前授权的原回执。
func (s *Service) Apply(ctx context.Context, actor Writer, in Delta) (uint64, error) {
	op, cancel, err := s.operation(ctx)
	if err != nil {
		return 0, err
	}
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	now, ok := s.observeLocked(op)
	if !ok {
		return 0, ErrUnavailable
	}
	dst := s.slot(in.Kind)
	if dst == nil || actor.Kind != in.Kind || actor.Scope != s.scope || dst.serverID != actor.ServerID ||
		dst.epoch != actor.Epoch || !actor.ExpiresAt.After(now) || in.Character != s.character {
		return 0, ErrDenied
	}
	if in.CommandID == (message.ID{}) {
		return 0, ErrInvalid
	}
	if in.Destination != (channel.RoutingKey{}) {
		if _, ok := dst.allowed[in.Destination]; !ok {
			return 0, ErrDenied
		}
	}
	if prior, exists := dst.receipts[in.CommandID]; exists {
		if prior.delta != in {
			return 0, ErrConflict
		}
		if !timely(op) {
			return 0, ErrUnavailable
		}
		return prior.revision, nil
	}
	if in.ExpectedRevision != dst.revision {
		return 0, ErrConflict
	}
	if len(dst.receipts) >= s.maxReceipts || dst.revision == math.MaxUint64 || !timely(op) {
		return 0, ErrUnavailable
	}
	dst.revision++
	dst.current = in.Destination
	dst.receipts[in.CommandID] = receipt{in, dst.revision}
	return dst.revision, nil
}

// AuthorizeSubscribe checks only fresh subscription admission for the exact current route.
// AuthorizeSubscribe 只检查确切当前路由上的新订阅准入。
func (s *Service) AuthorizeSubscribe(ctx context.Context, actor Player, key channel.RoutingKey) error {
	op, cancel, err := s.operation(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	now, ok := s.observeLocked(op)
	if !ok {
		return ErrUnavailable
	}
	dst := s.slot(key.Kind())
	if dst == nil || !key.Valid() || key.Scope() != s.scope || actor.Scope != s.scope ||
		actor.Account != s.account || !actor.ExpiresAt.After(now) || dst.revision == 0 || dst.current != key {
		return ErrDenied
	}
	if !timely(op) {
		return ErrUnavailable
	}
	return nil
}
