// Package groupmembership owns bounded local state for direct group membership.
// groupmembership 包管理直接群组成员的有界本地状态。
package groupmembership

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

// These tags close the owner to the supported direct-membership kinds.
// 这些标记将权威实现限定为受支持的直接成员关系类型。
type Alliance struct{}
type Guild struct{}
type Party struct{}
type Raid struct{}
type Kind interface {
	Alliance | Guild | Party | Raid
}

type outcomes struct{ invalid, denied, conflict, unavailable error }

var allianceOutcomes = outcomes{
	errors.New("invalid alliance membership request"),
	errors.New("alliance operation not authorized"),
	errors.New("alliance membership revision or command conflict"),
	errors.New("alliance operation unavailable"),
}
var guildOutcomes = outcomes{
	errors.New("invalid guild membership request"),
	errors.New("guild operation not authorized"),
	errors.New("guild membership revision or command conflict"),
	errors.New("guild operation unavailable"),
}

var partyOutcomes = outcomes{
	errors.New("invalid party membership request"),
	errors.New("party operation not authorized"),
	errors.New("party membership revision or command conflict"),
	errors.New("party operation unavailable"),
}
var raidOutcomes = outcomes{
	errors.New("invalid raid membership request"),
	errors.New("raid operation not authorized"),
	errors.New("raid membership revision or command conflict"),
	errors.New("raid operation unavailable"),
}

func ownerKind[K Kind]() (channel.ChannelKind, outcomes) {
	var k K
	switch any(k).(type) {
	case Alliance:
		return channel.KindAlliance, allianceOutcomes
	case Guild:
		return channel.KindGuild, guildOutcomes
	case Party:
		return channel.KindParty, partyOutcomes
	case Raid:
		return channel.KindRaid, raidOutcomes
	default:
		panic("unsupported membership owner type")
	}
}

// Errors returns the fixed invalid, denied, conflict, and unavailable errors.
// Errors 返回固定的无效、拒绝、冲突及不可用错误。
func Errors[K Kind]() (error, error, error, error) {
	_, e := ownerKind[K]()
	return e.invalid, e.denied, e.conflict, e.unavailable
}

// GroupID and CharacterID are independent of channel and account aliases.
// GroupID 和 CharacterID 独立于频道及账户别名。
type GroupID[K Kind] struct{ value message.ID }
type CharacterID struct{ value message.ID }

func ParseGroupID[K Kind](raw string) (GroupID[K], error) {
	v, err := message.ParseID(raw)
	return GroupID[K]{v}, err
}
func ParseCharacterID(raw string) (CharacterID, error) {
	v, err := message.ParseID(raw)
	return CharacterID{v}, err
}
func (id GroupID[K]) String() string  { return id.value.String() }
func (id CharacterID) String() string { return id.value.String() }

// Writer is created only by a trusted game-service authenticator. Request
// payload must not supply its assignment, epoch or validity.
// Writer 只能由可信游戏服务认证器构造；请求载荷不能指定其分配、代次或有效期。
type Writer[K Kind] struct {
	ServerID  string
	Scope     channel.ChannelScope
	Group     GroupID[K]
	Epoch     uint64
	ExpiresAt time.Time
}

// Player represents a verified account; the authority, not the player, binds a character.
// Player 表示已认证账户；角色由权威方绑定，而不是玩家指定。
type Player struct {
	Scope     channel.ChannelScope
	Account   string
	ExpiresAt time.Time
}

type Change struct {
	Character CharacterID
	Present   bool
}

type Delta[K Kind] struct {
	Route                      channel.RoutingKey
	Group                      GroupID[K]
	CommandID                  message.ID
	DefinitionRevision         uint64
	ExpectedMembershipRevision uint64
	Changes                    []Change
}

// Config binds one explicitly approved current writer and one account to an
// configured group. Writer credentials do not set these trusted bindings.
// Config 将一个已批准的当前写入方和一个账户绑定到配置群组；凭证不设置这些可信绑定。
type Config[K Kind] struct {
	Definition     channel.ChannelDefinition
	Group          GroupID[K]
	WriterServerID string
	WriterEpoch    uint64
	Account        string
	Character      CharacterID
	AllowSubscribe bool
	MaxChanges     int
	MaxMembers     int
	MaxReceipts    int
	Timeout        time.Duration
	Now            func() time.Time // Trusted and nonblocking; 可信且非阻塞。
}

type receiptKey[K Kind] struct {
	route   channel.RoutingKey
	group   GroupID[K]
	writer  string
	epoch   uint64
	command message.ID
}

type receipt struct {
	expected   uint64
	definition uint64
	changes    []Change
	revision   uint64
}

type member struct {
	present  bool
	revision uint64
}

// Service owns local revision, membership tombstones and receipts in one lock.
// Service 在同一锁内管理本地版本、成员墓碑及命令回执。
type Service[K Kind] struct {
	cfg         Config[K]
	mu          sync.Mutex
	lastClock   time.Time
	unavailable bool
	revision    uint64
	members     map[CharacterID]member
	receipts    map[receiptKey[K]]receipt
}

func New[K Kind](cfg Config[K]) (*Service[K], error) {
	kind, errs := ownerKind[K]()
	key := cfg.Definition.Key()
	if !key.Valid() || key.Kind() != kind || cfg.Definition.Revision() == 0 ||
		cfg.Definition.Lifecycle() != channel.ChannelActive || cfg.Group.String() == "" ||
		!validSubject(cfg.WriterServerID) || !validSubject(cfg.Account) || cfg.WriterServerID == cfg.Account ||
		cfg.WriterEpoch == 0 || cfg.Character.String() == "" ||
		cfg.MaxChanges <= 0 || cfg.MaxChanges > 32 || cfg.MaxMembers < cfg.MaxChanges || cfg.MaxMembers > 512 ||
		cfg.MaxReceipts <= 0 || cfg.MaxReceipts > 128 || cfg.Timeout <= 0 || cfg.Timeout > 5*time.Second || cfg.Now == nil {
		return nil, errs.invalid
	}
	return &Service[K]{cfg: cfg, members: make(map[CharacterID]member), receipts: make(map[receiptKey[K]]receipt)}, nil
}

func validSubject(raw string) bool { _, err := message.ParseID(raw); return err == nil }

func (s *Service[K]) operation(ctx context.Context) (context.Context, context.CancelFunc, error) {
	_, errs := ownerKind[K]()
	if s == nil || s.cfg.Now == nil || ctx == nil || ctx.Err() != nil {
		return nil, nil, errs.unavailable
	}
	op, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
	return op, cancel, nil
}

func expired(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	return !ok || ctx.Err() != nil || !time.Now().Before(deadline)
}

func (s *Service[K]) clockLocked() (time.Time, bool) {
	now := s.cfg.Now()
	if now.IsZero() || now.Before(s.lastClock) {
		return time.Time{}, false
	}
	s.lastClock = now
	return now, true
}

func (s *Service[K]) validWriter(writer Writer[K], now time.Time) bool {
	return writer.ServerID == s.cfg.WriterServerID && writer.Scope == s.cfg.Definition.Key().Scope() &&
		writer.Group == s.cfg.Group && writer.Epoch == s.cfg.WriterEpoch && writer.ExpiresAt.After(now)
}

// Apply checks current writer and immutable definition before consulting
// receipts. A matching current replay does not repeat the mutation. Locked
// state is unchanged for conflicting, expired, or over-capacity commands.
// Apply 在访问回执前检查当前写入方和不可变频道定义。同一当前命令重放不重复写入；
// 冲突、过期或超限命令不变更受锁保护的成员状态。
func (s *Service[K]) Apply(ctx context.Context, writer Writer[K], delta Delta[K]) (uint64, error) {
	_, errs := ownerKind[K]()
	op, cancel, err := s.operation(ctx)
	if err != nil {
		return 0, err
	}
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	now, ok := s.clockLocked()
	if !ok || expired(op) {
		return 0, errs.unavailable
	}
	if !s.validWriter(writer, now) || delta.Route != s.cfg.Definition.Key() || delta.Group != s.cfg.Group {
		return 0, errs.denied
	}
	if delta.DefinitionRevision != s.cfg.Definition.Revision() {
		return 0, errs.conflict
	}
	if delta.CommandID.String() == "" || len(delta.Changes) == 0 || len(delta.Changes) > s.cfg.MaxChanges || delta.ExpectedMembershipRevision == ^uint64(0) {
		return 0, errs.invalid
	}
	// Canonicalize a set, not an ordered stream; duplicate characters are invalid.
	// 规范化的是集合而不是有序流；同一角色不可出现多次。
	changes := slices.Clone(delta.Changes)
	slices.SortFunc(changes, func(a, b Change) int { return strings.Compare(a.Character.String(), b.Character.String()) })
	for i, ch := range changes {
		if ch.Character.String() == "" || (i > 0 && changes[i-1].Character == ch.Character) {
			return 0, errs.invalid
		}
	}
	key := receiptKey[K]{delta.Route, delta.Group, writer.ServerID, writer.Epoch, delta.CommandID}
	now, ok = s.clockLocked()
	if !ok || expired(op) {
		return 0, errs.unavailable
	}
	if !s.validWriter(writer, now) {
		return 0, errs.denied
	}
	if prior, exists := s.receipts[key]; exists {
		if prior.expected != delta.ExpectedMembershipRevision || prior.definition != delta.DefinitionRevision || !slices.Equal(prior.changes, changes) {
			return 0, errs.conflict
		}
		return prior.revision, nil
	}
	if delta.ExpectedMembershipRevision != s.revision {
		return 0, errs.conflict
	}
	if s.unavailable {
		return 0, errs.unavailable
	}
	added := 0
	for _, ch := range changes {
		if _, known := s.members[ch.Character]; !known {
			added++
		}
	}
	// Recheck writer validity at the commit fence. Only local map writes follow.
	// 在提交关口重新检查写入方有效期，之后仅执行本地映射写入。
	last, ok := s.clockLocked()
	if !ok || expired(op) {
		return 0, errs.unavailable
	}
	if !s.validWriter(writer, last) {
		return 0, errs.denied
	}
	if len(s.receipts) >= s.cfg.MaxReceipts || len(s.members)+added > s.cfg.MaxMembers {
		// Do not serve fresh memberships from a scope unable to accept its
		// current owner's new authoritative update. Existing receipts stay historical.
		// 如果无法接受当前权威方的新变更，则不再放行新成员请求；旧回执只表示历史结果。
		s.unavailable = true
		return 0, errs.unavailable
	}
	next := s.revision + 1
	for _, ch := range changes {
		s.members[ch.Character] = member{ch.Present, next}
	}
	s.receipts[key] = receipt{delta.ExpectedMembershipRevision, delta.DefinitionRevision, changes, next}
	s.revision = next
	return next, nil
}

// Authorize checks fresh subscription only, not existing socket revocation,
// publication, history, or recovery.
// Authorize 只检查新订阅，不能撤销现有套接字，不授权发布、历史或恢复。
func (s *Service[K]) Authorize(ctx context.Context, player Player, key channel.RoutingKey, action authorization.Action) error {
	_, errs := ownerKind[K]()
	op, cancel, err := s.operation(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	now, ok := s.clockLocked()
	if !ok || expired(op) {
		return errs.unavailable
	}
	if action != authorization.Subscribe || !s.cfg.AllowSubscribe || key != s.cfg.Definition.Key() ||
		player.Scope != key.Scope() || player.Account != s.cfg.Account || !player.ExpiresAt.After(now) {
		return errs.denied
	}
	if s.unavailable {
		return errs.unavailable
	}
	m := s.members[s.cfg.Character]
	if !m.present || m.revision == 0 || m.revision > s.revision {
		return errs.denied
	}
	return nil
}
