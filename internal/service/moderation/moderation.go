// Package moderation evaluates pairwise privacy for private messages.
// moderation 包为私信计算双边隐私规则。
package moderation

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const (
	maxAttempts = 3
	maxTimeout  = 3 * time.Second
	maxMute     = 365 * 24 * time.Hour
)

var (
	// ErrInvalid rejects malformed subjects, actions, and commands.
	// ErrInvalid 拒绝格式错误的主体、操作及命令。
	ErrInvalid = errors.New("invalid moderation request")
	// ErrConflict rejects stale mutations of the caller's own directional edge.
	// ErrConflict 拒绝基于过期版本修改调用者自己的单向关系。
	ErrConflict = errors.New("stale moderation revision")
	// ErrUnavailable means current authority or a write could not be confirmed.
	// ErrUnavailable 表示无法确认当前权威状态或写入。
	ErrUnavailable = errors.New("moderation authority unavailable")
)

// SubjectID is an opaque, tenant-local canonical account identifier.
// SubjectID 是租户内规范、不透明的账户标识。
type SubjectID struct{ id message.ID }

// ParseSubjectID validates the canonical account-ID grammar.
// ParseSubjectID 校验规范账户标识格式。
func ParseSubjectID(raw string) (SubjectID, error) {
	id, err := message.ParseID(raw)
	if err != nil {
		return SubjectID{}, ErrInvalid
	}
	return SubjectID{id: id}, nil
}

// String returns the canonical spelling, not a display name.
// String 返回规范标识，不是显示名称。
func (s SubjectID) String() string { return s.id.String() }

// Principal is a tenant/account binding resolved by trusted server code.
// Principal 是可信服务端解析出的租户与账户绑定。
type Principal struct {
	Tenant  channel.TenantID
	Subject SubjectID
}

func (p Principal) valid() bool { return p.Tenant.String() != "" && p.Subject.String() != "" }

// Pair is an unordered, tenant-qualified storage key with canonical ordering.
// Pair 是按规范顺序存储、带租户范围的无序关系键。
type Pair struct {
	tenant        channel.TenantID
	first, second SubjectID
}

// Tenant returns the authoritative namespace of both accounts.
// Tenant 返回两个账户共同的权威租户。
func (p Pair) Tenant() channel.TenantID { return p.tenant }

// First returns the lexically first opaque subject.
// First 返回按字典序排在前面的不透明主体。
func (p Pair) First() SubjectID { return p.first }

// Second returns the lexically second opaque subject.
// Second 返回按字典序排在后面的不透明主体。
func (p Pair) Second() SubjectID { return p.second }

// PairFor returns the structural canonical pair without authorizing either participant.
// PairFor 返回结构化规范关系对，不授予任一参与者权限。
func PairFor(a, b Principal) (Pair, error) {
	if !a.valid() || !b.valid() || a.Tenant != b.Tenant || a.Subject == b.Subject {
		return Pair{}, ErrInvalid
	}
	return makePair(a, b), nil
}

func makePair(a, b Principal) Pair {
	if a.Subject.String() < b.Subject.String() {
		return Pair{tenant: a.Tenant, first: a.Subject, second: b.Subject}
	}
	return Pair{tenant: a.Tenant, first: b.Subject, second: a.Subject}
}

// Edge is one owner's setting. A mute suppresses incoming sends by its peer,
// but does not alone hide prior history.
// Edge 是一方的设置。静音阻止对方发来的新私信，但不会单独隐藏已有历史。
type Edge struct {
	Revision   uint64
	Blocked    bool
	MutedUntil time.Time
}

// Snapshot is the complete authoritative pair record. Storage must retain its
// revision after settings are cleared; a missing pair is explicit revision zero.
// Snapshot 是完整的权威关系记录。设置清除后存储必须保留版本；缺失关系显式使用零版本。
type Snapshot struct {
	Pair     Pair
	Revision uint64
	First    Edge
	Second   Edge
}

func (s Snapshot) valid(pair Pair) bool {
	return s.Pair == pair && s.First.Revision <= s.Revision && s.Second.Revision == s.Revision-s.First.Revision &&
		(s.First.Revision != 0 || s.First == (Edge{})) && (s.Second.Revision != 0 || s.Second == (Edge{}))
}

// Repository supplies fresh pair reads and atomic conditional replacement. A
// missing row must produce Snapshot{Pair: key}; only a revision mismatch may
// return ErrConflict from CAS. Implementations must honor cancellation.
// Repository 提供当前关系读取及原子条件替换。无记录时返回 Snapshot{Pair: key}；
// CAS 仅在版本不匹配时返回 ErrConflict。实现必须响应取消。
type Repository interface {
	Load(context.Context, Pair) (Snapshot, error)
	CompareAndSwap(ctx context.Context, expected uint64, next Snapshot) error
}

// PrivateAction is a private communication operation checked by the overlay.
// PrivateAction 表示由此叠加策略核验的私信操作。
type PrivateAction uint8

const (
	// Send checks whether the actor can send to its peer under moderation.
	// Send 检查主体是否可在审核策略下向对方发私信。
	Send PrivateAction = iota + 1
	// History checks whether either account's block conceals private history.
	// History 检查任一方的屏蔽是否隐藏私信历史。
	History
)

// Decision is a moderation outcome. Permit is not a general authorization grant.
// Decision 是审核策略结果。Permit 不是完整的授权许可。
type Decision uint8

const (
	// Deny is the default, including unavailable authority and active mutes.
	// Deny 是默认结果，包括权威不可用和静音生效。
	Deny Decision = iota
	// Conceal hides the pair without exposing which party blocked whom.
	// Conceal 隐藏关系，不暴露屏蔽方向。
	Conceal
	// Permit means no pairwise moderation rule denied the operation.
	// Permit 表示没有双边审核规则拒绝该操作。
	Permit
)

// Change identifies the caller-only directional setting to alter.
// Change 表示只能修改调用者自身方向的设置。
type Change uint8

const (
	// Block sets the actor's directed block.
	// Block 设置主体的单向屏蔽。
	Block Change = iota + 1
	// Unblock clears the actor's directed block.
	// Unblock 清除主体的单向屏蔽。
	Unblock
	// Mute inhibits peer-to-actor sends through an expiration instant.
	// Mute 阻止对方向主体发送私信，直到指定过期时刻。
	Mute
	// Unmute clears the actor's inbound mute.
	// Unmute 清除主体的入站静音。
	Unmute
)

// Mutation carries the expected version of the caller's edge, not the pair.
// Until must be set only for Mute.
// Mutation 携带调用者关系版本，而非整个关系对版本。Until 只能为 Mute 设置。
type Mutation struct {
	Change           Change
	ExpectedRevision uint64
	Until            time.Time
}

// Config bounds authority queries and mute duration, and injects a trusted clock.
// Config 限制权威查询及静音时长，并注入可信时钟。
type Config struct {
	Timeout time.Duration
	MaxMute time.Duration
	Now     func() time.Time
}

// Service checks and mutates private pairwise restrictions.
// Service 校验并变更双边私信限制。
type Service struct {
	store  Repository
	config Config
}

// New requires an authoritative repository and explicit fail-closed budgets.
// New 要求权威存储和明确的默认拒绝预算。
func New(store Repository, config Config) (*Service, error) {
	if store == nil || config.Now == nil || config.Timeout <= 0 || config.Timeout > maxTimeout ||
		config.MaxMute <= 0 || config.MaxMute > maxMute {
		return nil, ErrInvalid
	}
	return &Service{store: store, config: config}, nil
}

// CheckPrivate checks the current pair for private acceptance/history. A caller
// must still enforce authenticated route and channel policy independently.
// CheckPrivate 为私信接收及历史读取校验当前关系。调用方仍需独立校验认证路由和频道策略。
func (s *Service) CheckPrivate(ctx context.Context, actor, peer Principal, action PrivateAction) (Decision, error) {
	if ctx == nil || !actor.valid() || !peer.valid() || (action != Send && action != History) {
		return Deny, ErrInvalid
	}
	if actor.Tenant != peer.Tenant || actor.Subject == peer.Subject {
		return Conceal, nil
	}
	if s.store == nil {
		return Deny, ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, s.config.Timeout)
	defer cancel()
	pair := makePair(actor, peer)
	current, err := s.load(ctx, pair)
	if err != nil {
		return Deny, err
	}
	if current.First.Blocked || current.Second.Blocked {
		return Conceal, nil
	}
	if action == Send {
		now := s.config.Now()
		if now.IsZero() || ctx.Err() != nil {
			return Deny, unavailable(ctx.Err())
		}
		incoming := current.First
		if pair.second == peer.Subject {
			incoming = current.Second
		}
		if now.Before(incoming.MutedUntil) {
			return Deny, nil
		}
	}
	return Permit, nil
}

// Apply changes only the actor's edge. Opposite-edge races retry internally;
// the caller never receives the peer's revision or directional settings.
// Apply 只变更主体自身的关系。反向关系争用在内部有限重试，调用方不会收到
// 对方的版本或单向设置。
func (s *Service) Apply(ctx context.Context, actor, peer Principal, cmd Mutation) (uint64, error) {
	if ctx == nil || !actor.valid() || !peer.valid() || actor.Tenant != peer.Tenant || actor.Subject == peer.Subject ||
		cmd.Change < Block || cmd.Change > Unmute || (cmd.Change != Mute && !cmd.Until.IsZero()) {
		return 0, ErrInvalid
	}
	if s.store == nil {
		return 0, ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, s.config.Timeout)
	defer cancel()
	pair := makePair(actor, peer)
	for range maxAttempts {
		current, err := s.load(ctx, pair)
		if err != nil {
			return 0, err
		}
		next := current
		edge := &next.First
		if pair.second == actor.Subject {
			edge = &next.Second
		}
		if edge.Revision != cmd.ExpectedRevision {
			return 0, ErrConflict
		}
		if current.Revision == math.MaxUint64 {
			return 0, ErrUnavailable
		}
		switch cmd.Change {
		case Block:
			edge.Blocked = true
		case Unblock:
			edge.Blocked = false
		case Mute:
			now := s.config.Now()
			if now.IsZero() {
				return 0, ErrUnavailable
			}
			if !cmd.Until.After(now) || cmd.Until.Sub(now) > s.config.MaxMute {
				return 0, ErrInvalid
			}
			edge.MutedUntil = cmd.Until.UTC()
		case Unmute:
			edge.MutedUntil = time.Time{}
		}
		edge.Revision++
		next.Revision++
		if err := ctx.Err(); err != nil {
			return 0, unavailable(err)
		}
		writeErr := s.store.CompareAndSwap(ctx, current.Revision, next)
		if err := ctx.Err(); err != nil {
			return 0, unavailable(err)
		}
		switch {
		case writeErr == nil:
			return edge.Revision, nil
		case errors.Is(writeErr, ErrConflict):
			continue
		default:
			return 0, ErrUnavailable
		}
	}
	return 0, ErrUnavailable
}

func (s *Service) load(ctx context.Context, pair Pair) (Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return Snapshot{}, unavailable(err)
	}
	current, readErr := s.store.Load(ctx, pair)
	if err := ctx.Err(); err != nil {
		return Snapshot{}, unavailable(err)
	}
	if readErr != nil || !current.valid(pair) {
		return Snapshot{}, ErrUnavailable
	}
	return current, nil
}

func unavailable(cause error) error {
	return errors.Join(ErrUnavailable, cause)
}
