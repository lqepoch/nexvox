package memory

import (
	"context"
	"math"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/domain/session"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

type auditGrantKey struct {
	actor, peer moderation.Principal
	action      moderation.Change
}
type auditGrant struct {
	version uint64
	allowed bool
}
type auditRecord struct {
	event  moderation.AuditEvent
	digest [32]byte
}
type localAuditCommitter[P GenerationPrincipal] struct{ owner *AuditedModeration[P] }

// AuditedModeration owns the real local generation and policy state, audit and
// command receipts under one gate. It is dormant; restart loses all state.
// AuditedModeration 用同一把锁管理真实本地代次、策略状态、审计及命令回执。
// 本组件未挂载；重启后所有状态丢失。
type AuditedModeration[P GenerationPrincipal] struct {
	sessions    *SessionGenerationStore[P]
	moderation  *ModerationRepository
	service     *moderation.AuditedService
	grants      map[auditGrantKey]auditGrant
	records     map[[32]byte]auditRecord
	capacity    int
	timeout     time.Duration
	ownBlocks   *localBlockProfile
	privatePair *privatePairState
	privateSend *privatePairSendState
}

// NewAuditedModeration sets one shared cap across authority, grant tombstones,
// pairs, and event/receipt slots. No live entry is evicted to honor a write.
// NewAuditedModeration 为权限、授权墓碑、关系及事件/回执设置共享容量；不会为写入驱逐现有记录。
func NewAuditedModeration[P GenerationPrincipal](capacity int, cfg moderation.AuditConfig) (*AuditedModeration[P], error) {
	if capacity < 1 || capacity > maxModerationPairs {
		return nil, moderation.ErrInvalid
	}
	gate := make(chan struct{}, 1)
	owner := &AuditedModeration[P]{
		moderation: &ModerationRepository{gate: gate, auditedOnly: true, capacity: capacity, rows: make(map[moderation.Pair]moderation.Snapshot)},
		grants:     make(map[auditGrantKey]auditGrant), records: make(map[[32]byte]auditRecord), capacity: capacity, timeout: cfg.Timeout,
	}
	owner.sessions = &SessionGenerationStore[P]{gate: gate, capacity: capacity, rows: make(map[sessionAuthorityKey]sessionAuthorityRow),
		freeSlot: func() bool { return owner.usedLocked() < owner.capacity }}
	service, err := moderation.NewAudited(localAuditCommitter[P]{owner}, cfg)
	if err != nil {
		return nil, err
	}
	owner.service = service
	return owner, nil
}

// Generations returns the identical authority used by commits, for trusted
// account initialization and revocation. It does not issue credentials.
// Generations 返回提交所用的同一权威，供可信账户初始化与撤销使用，不签发凭据。
func (a *AuditedModeration[P]) Generations() *SessionGenerationStore[P] { return a.sessions }

// Review returns the actual moderation snapshot repository. Its legacy CAS is disabled.
// Review 返回实际审核快照存储，其旧版 CAS 已禁用。
func (a *AuditedModeration[P]) Review() moderation.Repository { return a.moderation }

// Apply accepts only trusted authenticated and grant-version bindings; never
// construct an AuditBinding using transport input or a freshly read generation
// for an old credential. The local fixture does not prove account issuance.
// Apply 只接受可信认证和授权版本绑定；不得用传输输入或为旧凭据重新读取代次来构造绑定。
// 本地夹具不验证账户签发。
func (a *AuditedModeration[P]) Apply(ctx context.Context, b moderation.AuditBinding, c moderation.AuditedCommand) (uint64, error) {
	if a == nil {
		return 0, moderation.ErrUnavailable
	}
	return a.service.Apply(ctx, b, c)
}

// ChangeGrant advances one exact local grant; trusted provisioning only.
// A deny retains its revision so allow→deny→allow cannot replay old bindings.
// ChangeGrant 推进一个确切本地授权，仅供可信配置；拒绝保留版本，防止复授后旧绑定重放。
func (a *AuditedModeration[P]) ChangeGrant(ctx context.Context, actor, peer moderation.Principal, action moderation.Change, expected uint64, allowed bool) (uint64, error) {
	actorKey, err := moderationAccountKey(actor)
	peerKey, otherErr := moderationAccountKey(peer)
	if a == nil || err != nil || otherErr != nil || actor.Tenant != peer.Tenant || actor == peer ||
		action < moderation.Block || action > moderation.Unmute || expected == math.MaxUint64 {
		return 0, moderation.ErrInvalid
	}
	if err := a.moderation.lock(ctx); err != nil {
		return 0, moderation.ErrUnavailable
	}
	defer a.moderation.unlock()
	if a.sessions.rows[actorKey].generation == 0 || a.sessions.rows[peerKey].generation == 0 {
		return 0, moderation.ErrAuditDenied
	}
	key := auditGrantKey{actor, peer, action}
	prior, exists := a.grants[key]
	if prior.version != expected {
		return 0, moderation.ErrConflict
	}
	if !exists && a.usedLocked() >= a.capacity {
		return 0, moderation.ErrUnavailable
	}
	if ctx.Err() != nil {
		return 0, moderation.ErrUnavailable
	}
	a.grants[key] = auditGrant{expected + 1, allowed}
	return expected + 1, nil
}

func (a *AuditedModeration[P]) usedLocked() int {
	used := len(a.sessions.rows) + len(a.grants) + len(a.moderation.rows) + 2*len(a.records)
	if a.privatePair != nil {
		used += privatePairSlots
	}
	if a.privateSend != nil {
		used += privateSendGrantSlots + privateSendRowSlots*a.privateSend.limit
	}
	return used
}

func moderationAccountKey(p moderation.Principal) (sessionAuthorityKey, error) {
	id, err := message.ParseID(p.Subject.String())
	if err != nil || p.Tenant.String() == "" {
		return sessionAuthorityKey{}, moderation.ErrInvalid
	}
	return sessionAuthorityKey{tenant: p.Tenant, user: id}, nil
}

func (c localAuditCommitter[P]) CommitAuthorized(ctx context.Context, p moderation.PreparedAudit) (uint64, error) {
	b := p.Binding()
	pair, pairErr := p.Pair()
	actor, actorErr := moderationAccountKey(b.Actor)
	peer, peerErr := moderationAccountKey(b.Peer)
	if pairErr != nil || actorErr != nil || peerErr != nil {
		return 0, moderation.ErrAuditDenied
	}
	a := c.owner
	if err := a.moderation.lock(ctx); err != nil {
		return 0, moderation.ErrUnavailable
	}
	defer a.moderation.unlock()

	if err := a.checkLocalBlockMutationLocked(ctx, b, p.Mutation().Change); err != nil {
		return 0, err
	}

	// One gate is shared with actual generation advancement and grant changes.
	// 同一把锁也保护真实代次推进与授权变更。
	grant := a.grants[auditGrantKey{b.Actor, b.Peer, p.Mutation().Change}]
	if a.sessions.rows[actor].generation != session.Generation(b.Generation) || a.sessions.rows[peer].generation == 0 ||
		!grant.allowed || grant.version != b.GrantRevision {
		return 0, moderation.ErrAuditDenied
	}
	event := p.Event()
	if stored, exists := a.records[event.Operation]; exists {
		if err := a.checkLocalBlockMutationLocked(ctx, b, p.Mutation().Change); err != nil {
			return 0, err
		}
		if stored.digest != p.ReplayDigest() {
			return 0, moderation.ErrConflict
		}
		return stored.event.OwnerSequence, nil
	}
	current, exists := a.moderation.rows[pair]
	if !exists {
		current = moderation.Snapshot{Pair: pair}
	}
	// Sample the actual local clock under the shared gate; no caller callback.
	// 在共享锁内采样实际本地时钟，不执行调用方回调。
	next, err := p.Transition(current, time.Now())
	if err != nil {
		return 0, err
	}
	needed := 2
	if !exists {
		needed++
	}
	if a.usedLocked()+needed > a.capacity || ctx.Err() != nil {
		return 0, moderation.ErrUnavailable
	}

	if err := a.checkLocalBlockMutationLocked(ctx, b, p.Mutation().Change); err != nil {
		return 0, err
	}

	// No fallible step follows the first write; visibility changes together.
	// 首次写入后没有可失败步骤，记录在同一边界变为可见。
	if send := a.privateSend; send != nil && send.profile.pair == pair && p.Mutation().Change == moderation.Block &&
		!current.First.Blocked && !current.Second.Blocked && (next.First.Blocked || next.Second.Blocked) {
		// Only the first effective committed block cuts the accepted-visibility epoch.
		// 只有首次生效并提交的阻止操作才切断已接收消息的可见范围。
		send.hiddenThrough = len(send.order)
	}
	a.moderation.rows[pair] = next
	a.records[event.Operation] = auditRecord{event: event, digest: p.ReplayDigest()}
	return event.OwnerSequence, nil
}
