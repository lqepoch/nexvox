package moderation

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/message"
)

// ErrAuditDenied conceals unauthorized, revoked and inaccessible scopes.
// ErrAuditDenied 隐藏未授权、已撤销和不可访问的作用域。
var ErrAuditDenied = errors.New("moderation mutation denied")

// AuditBinding is supplied only by trusted authentication and exact peer
// resolution. A generation is a fence input, not a validated grant.
// AuditBinding 仅由可信认证及确切对方解析提供；代次是栅栏输入，不是已核验授权。
type AuditBinding struct {
	Actor, Peer   Principal
	Generation    uint64
	GrantRevision uint64
}

// AuditedCommand identifies the exact logical owner-edge mutation on all retries.
// AuditedCommand 标识所有重试中针对所有者关系的确切逻辑变更。
type AuditedCommand struct {
	CommandID string
	Mutation  Mutation
}

// AuditEvent is an internal at-rest event, not a client response or log entry.
// It contains no raw identity, command ID, credential, peer state or payload.
// It has no authoritative commit time or operator attribution. If required, use
// separately access-controlled audit metadata recorded in the same transaction;
// do not treat a caller timestamp or a pseudonym as either fact.
// AuditEvent 是内部存储事件，不是客户端响应或日志条目；不含原始身份、命令标识、凭据、对方状态或载荷。
// 其中没有权威提交时间或操作者归属；如有需要，在同一事务中写入单独访问控制的元数据，
// 不得以调用方时间或化名代替这两项事实。
type AuditEvent struct {
	Version       uint8
	OwnerScope    [32]byte
	Operation     [32]byte
	OwnerSequence uint64
	Action        Change
}

// PreparedAudit holds trusted binding and derived transaction inputs. Never log it.
// PreparedAudit 保存可信绑定与派生事务输入，绝不得记录到日志。
type PreparedAudit struct {
	binding  AuditBinding
	mutation Mutation
	event    AuditEvent
	digest   [32]byte
	maxMute  time.Duration
}

// Binding returns exact trusted authority inputs, never an existing credential.
// Binding 返回确切的可信权威输入，不返回凭据。
func (p PreparedAudit) Binding() AuditBinding { return p.binding }

// Mutation returns the canonical directional edit and expected owner revision.
// Mutation 返回规范的单向变更和预期所有者版本。
func (p PreparedAudit) Mutation() Mutation { return p.mutation }

// Event returns the projected event to commit atomically with the first mutation.
// Event 返回必须与首次变更原子提交的事件投影。
func (p PreparedAudit) Event() AuditEvent { return p.event }

// ReplayDigest binds the operation key to exact command semantics.
// ReplayDigest 将操作键绑定到确切命令语义。
func (p PreparedAudit) ReplayDigest() [32]byte { return p.digest }

// MuteLimit is the bound applied by the authority for new mutes at commit time.
// MuteLimit 是权威来源在提交新静音时执行的限制。
func (p PreparedAudit) MuteLimit() time.Duration { return p.maxMute }

// Pair returns the canonical typed state key after checking the binding shape.
// Pair 检查绑定形式后返回规范的类型化状态键。
func (p PreparedAudit) Pair() (Pair, error) {
	b := p.binding
	if !b.Actor.valid() || !b.Peer.valid() || b.Actor.Tenant != b.Peer.Tenant || b.Actor.Subject == b.Peer.Subject || b.Generation == 0 || b.GrantRevision == 0 {
		return Pair{}, ErrAuditDenied
	}
	return makePair(b.Actor, b.Peer), nil
}

// Transition derives a new owner edge from a current authoritative snapshot.
// It never checks current grants or receipts; use only inside the commit fence.
// Transition 从当前权威快照推导新的所有者关系；不检查当前授权或回执，仅在提交栅栏内使用。
func (p PreparedAudit) Transition(current Snapshot, now time.Time) (Snapshot, error) {
	pair, err := p.Pair()
	if err != nil || !current.valid(pair) || now.IsZero() {
		return Snapshot{}, ErrUnavailable
	}
	edge := &current.First
	if p.binding.Actor.Subject == pair.Second() {
		edge = &current.Second
	}
	m := p.mutation
	if edge.Revision != m.ExpectedRevision {
		return Snapshot{}, ErrConflict
	}
	if current.Revision == math.MaxUint64 {
		return Snapshot{}, ErrUnavailable
	}
	switch m.Change {
	case Block:
		edge.Blocked = true
	case Unblock:
		edge.Blocked = false
	case Mute:
		if !m.Until.After(now) || m.Until.Sub(now) > p.maxMute {
			return Snapshot{}, ErrInvalid
		}
		edge.MutedUntil = m.Until.UTC()
	case Unmute:
		edge.MutedUntil = time.Time{}
	default:
		return Snapshot{}, ErrInvalid
	}
	current.Revision++
	edge.Revision++
	return current, nil
}

// AuditedCommitter must atomically check current exact actor, peer, generation
// and an affirmative per-action grant at exactly GrantRevision BEFORE receipt lookup or state mutation. Exact
// authorized replay returns the original sequence, including after mute
// expiry; changed replay or stale owner revision returns ErrConflict. New
// operations validate time-dependent eligibility at the authorized write
// boundary and atomically commit the owned edge, event and receipt. Use
// canonical typed pair and owner for mutation state, never audit pseudonyms. ErrAuditDenied
// conceals missing or revoked authority. Errors/timeouts do not prove rollback.
// AuditedCommitter 必须先原子检查当前确切主体、对方、代次和确切版本的操作允许授权，再查找回执或变更。
// 授权的原样重放返回原版本，即使静音已到期；变更重放或过期所有者版本返回 ErrConflict。
// 新操作在可信写入边界校验与时钟有关的资格，同时提交所有者关系、事件和回执。
// 变更状态使用规范类型的关系对和所有者，不使用审计化名。
// ErrAuditDenied 隐藏不存在或已撤销的授权；错误或超时并不证明回滚。
type AuditedCommitter interface {
	CommitAuthorized(context.Context, PreparedAudit) (uint64, error)
}

// AuditConfig names an independently managed key and finite budgets. Keep the
// key stable across the receipt-retention and audit correlation horizons.
// Changing it requires preserving replay lookup claims and audit correlation;
// do not start a new namespace with live receipts. Mutation keys never use it.
// AuditConfig 指定独立管理的密钥和有界时限；在回执保留及审计关联期内保持稳定。
// 轮换须保留重放查询及审计关联；仍有有效回执时不得另启命名空间。变更状态键不使用该密钥。
type AuditConfig struct {
	Key     [32]byte
	Timeout time.Duration
	MaxMute time.Duration
}

// AuditedService prepares and delegates one transaction. It owns no storage,
// log sink, external endpoint, authority check implementation or automatic retry.
// AuditedService 准备并委托一个事务，不持有存储、日志目的地、外部端点、权限检查实现或自动重试。
type AuditedService struct {
	store AuditedCommitter
	cfg   AuditConfig
}

// NewAudited constructs the dormant audited mutation boundary.
// NewAudited 构建未挂载的审计变更边界。
func NewAudited(store AuditedCommitter, cfg AuditConfig) (*AuditedService, error) {
	if store == nil || cfg.Key == ([32]byte{}) || cfg.Timeout <= 0 || cfg.Timeout > maxTimeout ||
		cfg.MaxMute <= 0 || cfg.MaxMute > maxMute {
		return nil, ErrInvalid
	}
	return &AuditedService{store, cfg}, nil
}

// Apply returns only the caller-edge sequence from a confirmed transaction.
// Apply 仅返回已确认事务中调用方关系的版本。
func (s *AuditedService) Apply(ctx context.Context, b AuditBinding, c AuditedCommand) (uint64, error) {
	if s == nil || s.store == nil || ctx == nil || ctx.Err() != nil {
		return 0, ErrUnavailable
	}
	if !b.Actor.valid() || !b.Peer.valid() || b.Actor.Tenant != b.Peer.Tenant ||
		b.Actor.Subject == b.Peer.Subject || b.Generation == 0 || b.GrantRevision == 0 {
		return 0, ErrAuditDenied
	}
	p, err := s.prepare(b, c)
	if err != nil {
		return 0, err
	}
	op, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
	defer cancel()
	if op.Err() != nil {
		return 0, ErrUnavailable
	}
	seq, err := s.store.CommitAuthorized(op, p)
	if op.Err() != nil {
		return 0, ErrUnavailable
	}
	switch {
	case errors.Is(err, ErrAuditDenied):
		return 0, ErrAuditDenied
	case errors.Is(err, ErrConflict):
		return 0, ErrConflict
	case errors.Is(err, ErrInvalid):
		return 0, ErrInvalid
	case err != nil || seq != p.event.OwnerSequence:
		return 0, ErrUnavailable
	default:
		return seq, nil
	}
}

func (s *AuditedService) prepare(b AuditBinding, c AuditedCommand) (PreparedAudit, error) {
	m := c.Mutation
	if _, err := message.ParseID(c.CommandID); err != nil || m.ExpectedRevision == ^uint64(0) ||
		m.Change < Block || m.Change > Unmute || (m.Change == Mute && m.Until.IsZero()) || (m.Change != Mute && !m.Until.IsZero()) {
		return PreparedAudit{}, ErrInvalid
	}
	m.Until = m.Until.UTC()
	if !m.Until.IsZero() && (m.Until.Year() < 1 || m.Until.Year() > 9999) {
		return PreparedAudit{}, ErrInvalid
	}
	// Direction belongs to the authenticated owner, not the order of pair storage.
	// 方向属于已认证所有者，不取决于关系存储排序。
	scope := s.auditMAC("nexvox-moderation-owner-v1", b.Actor.Tenant.String(), b.Actor.Subject.String(), b.Peer.Subject.String())
	// All four change variants share one logical command namespace per
	// tenant+actor. Peer and exact operation semantics are digest inputs only.
	// 四种变更共用同一租户与主体的逻辑命令空间。对方及确切操作语义仅绑定到摘要。
	operation := s.auditMAC("nexvox-audited-moderation-v1", b.Actor.Tenant.String(), b.Actor.Subject.String(), c.CommandID)
	state := binary.BigEndian.AppendUint64([]byte{byte(m.Change)}, m.ExpectedRevision)
	state = binary.BigEndian.AppendUint64(state, uint64(m.Until.Unix()))
	state = binary.BigEndian.AppendUint32(state, uint32(m.Until.Nanosecond()))
	digest := s.auditMAC("nexvox-moderation-command-v1", string(operation[:]), string(scope[:]), string(state))
	return PreparedAudit{binding: b, mutation: m, digest: digest, maxMute: s.cfg.MaxMute,
		event: AuditEvent{Version: 1, OwnerScope: scope, Operation: operation, OwnerSequence: m.ExpectedRevision + 1, Action: m.Change}}, nil
}

func (s *AuditedService) auditMAC(domain string, values ...string) [32]byte {
	h := hmac.New(sha256.New, s.cfg.Key[:])
	_, _ = h.Write([]byte(domain))
	var n [8]byte
	for _, value := range values {
		binary.BigEndian.PutUint64(n[:], uint64(len(value)))
		_, _ = h.Write(n[:])
		_, _ = h.Write([]byte(value))
	}
	var out [32]byte
	h.Sum(out[:0])
	return out
}
