package memory

import (
	"context"
	"crypto/rand"
	"math"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/domain/session"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

// Two directional read grants and one opaque locator share the existing owner's cap.
// 两条方向性读取授权及一个不透明定位符共用现有权威的容量。
const privatePairSlots = 3

type privatePairState struct {
	blocks  *localBlockProfile
	grants  [2]auditGrant
	seed    message.ID
	locator message.ID
}

// PrivatePairAuthority is the dormant, volatile read authority for one existing local pair.
// PrivatePairAuthority 是一个现有本地配对的未挂载易失读取权威。
type PrivatePairAuthority[P GenerationPrincipal] struct {
	owner *AuditedModeration[P]
	state *privatePairState
}

// PrivatePairReadEvidence has no authority by itself and exposes no locator.
// PrivatePairReadEvidence 本身不授予权限，也不公开定位符。
type PrivatePairReadEvidence struct {
	state                                 *privatePairState
	credential                            LocalBlockCredential
	locator                               message.ID
	peer                                  moderation.Principal
	peerGeneration                        session.Generation
	callerBan, peerBan, grant, moderation uint64
}

func (PrivatePairReadEvidence) String() string   { return "private pair read evidence" }
func (PrivatePairReadEvidence) GoString() string { return "private pair read evidence" }

// EnablePrivatePairRead binds two explicit directional grants in bootstrap account order.
// The random seed does not become an allocated locator until authorization succeeds.
// EnablePrivatePairRead 按启动账户顺序绑定两项显式方向性授权。
// 随机值只有在授权成功后才成为已分配定位符。
func (l *LocalOwnBlocks[P]) EnablePrivatePairRead(ctx context.Context, readAllowed [2]bool) (*PrivatePairAuthority[P], error) {
	if l == nil || l.owner == nil || l.profile == nil || ctx == nil || ctx.Err() != nil {
		return nil, moderation.ErrUnavailable
	}
	if !readAllowed[0] && !readAllowed[1] {
		return nil, moderation.ErrInvalid
	}
	op, cancel := context.WithTimeout(ctx, l.owner.timeout)
	defer cancel()
	seed, err := message.ParseID("dm-" + rand.Text())
	if err != nil {
		return nil, moderation.ErrUnavailable
	}
	a := l.owner
	if err := a.moderation.lock(op); err != nil {
		return nil, moderation.ErrUnavailable
	}
	defer a.moderation.unlock()
	// Preserve room for an independent first moderation mutation.
	// 为首次独立审核变更保留容量。
	if a.ownBlocks != l.profile || a.privatePair != nil || a.capacity-a.usedLocked() < privatePairSlots+3 || !localBlockCurrent(op, time.Now()) {
		return nil, moderation.ErrUnavailable
	}
	s := &privatePairState{blocks: l.profile, seed: seed, grants: [2]auditGrant{{version: 1, allowed: readAllowed[0]}, {version: 1, allowed: readAllowed[1]}}}
	a.privatePair = s
	return &PrivatePairAuthority[P]{owner: a, state: s}, nil
}

// ChangeReadGrant is trusted owner provisioning, never a player command.
// Denials retain a version, so deny then allow cannot revive old evidence.
// ChangeReadGrant 仅供可信权威配置，不是玩家命令。
// 拒绝保留版本，因此重新允许不会恢复旧证据。
func (p *PrivatePairAuthority[P]) ChangeReadGrant(ctx context.Context, actor moderation.Principal, expected uint64, allow bool) (uint64, error) {
	op, unlock, err := p.lock(ctx)
	if err != nil {
		return 0, err
	}
	defer unlock()
	i, ok := p.actorIndex(actor)
	if !ok {
		return 0, moderation.ErrAuditDenied
	}
	prior := p.state.grants[i]
	if prior.version != expected || expected == math.MaxUint64 {
		return 0, moderation.ErrConflict
	}
	if !localBlockCurrent(op, time.Now()) {
		return 0, moderation.ErrUnavailable
	}
	p.state.grants[i] = auditGrant{version: expected + 1, allowed: allow}
	return expected + 1, nil
}

// AuthorizeRead obtains current scoped evidence, using trusted ingress credentials only.
// AuthorizeRead 仅使用可信入口凭据获取当前作用域证据。
func (p *PrivatePairAuthority[P]) AuthorizeRead(ctx context.Context, credential LocalBlockCredential) (PrivatePairReadEvidence, error) {
	op, unlock, err := p.lock(ctx)
	if err != nil {
		return PrivatePairReadEvidence{}, err
	}
	defer unlock()
	evidence, err := p.snapshot(op, credential)
	if err != nil {
		return PrivatePairReadEvidence{}, err
	}
	if p.state.locator == (message.ID{}) {
		p.state.locator, p.state.seed = p.state.seed, message.ID{}
	}
	evidence.locator = p.state.locator
	return evidence, nil
}

// ResolveRead releases only the local locator after a fresh exact recheck.
// It does not authorize a subsequent body read; that future owner must fence release again.
// ResolveRead 经重新精确核验后仅返回本地定位符。
// 不授权后续正文读取；未来的所有者需在发布正文前再次核验。
func (p *PrivatePairAuthority[P]) ResolveRead(ctx context.Context, credential LocalBlockCredential, expected PrivatePairReadEvidence) (message.ID, error) {
	op, unlock, err := p.lock(ctx)
	if err != nil {
		return message.ID{}, err
	}
	defer unlock()
	if expected.state != p.state || expected.locator == (message.ID{}) {
		return message.ID{}, moderation.ErrAuditDenied
	}
	actual, err := p.snapshot(op, credential)
	if err != nil {
		return message.ID{}, err
	}
	if actual != expected {
		return message.ID{}, moderation.ErrAuditDenied
	}
	return actual.locator, nil
}

func (p *PrivatePairAuthority[P]) actorIndex(actor moderation.Principal) (int, bool) {
	switch actor {
	case p.state.blocks.accounts[0]:
		return 0, true
	case p.state.blocks.accounts[1]:
		return 1, true
	default:
		return 0, false
	}
}

func (p *PrivatePairAuthority[P]) lock(ctx context.Context) (context.Context, func(), error) {
	if p == nil || p.owner == nil || p.state == nil || ctx == nil || ctx.Err() != nil {
		return nil, nil, moderation.ErrUnavailable
	}
	op, cancel := context.WithTimeout(ctx, p.owner.timeout)
	if err := p.owner.moderation.lock(op); err != nil {
		cancel()
		return nil, nil, moderation.ErrUnavailable
	}
	unlock := func() { p.owner.moderation.unlock(); cancel() }
	if !localBlockCurrent(op, time.Now()) {
		unlock()
		return nil, nil, moderation.ErrUnavailable
	}
	if p.owner.privatePair != p.state || p.owner.ownBlocks != p.state.blocks {
		unlock()
		return nil, nil, moderation.ErrAuditDenied
	}
	return op, unlock, nil
}

func (p *PrivatePairAuthority[P]) snapshot(ctx context.Context, credential LocalBlockCredential) (PrivatePairReadEvidence, error) {
	i, known := p.actorIndex(credential.Actor)
	if !known || p.state.grants[i].version == 0 || !p.state.grants[i].allowed {
		return PrivatePairReadEvidence{}, moderation.ErrAuditDenied
	}
	credential.ExpiresAt = credential.ExpiresAt.UTC()
	fence := localBlockFence{profile: p.state.blocks, credential: credential}
	if err := p.owner.checkLocalBlockCallerLocked(ctx, fence); err != nil {
		return PrivatePairReadEvidence{}, err
	}
	peer := p.state.blocks.accounts[1-i]
	callerKey, actorErr := moderationAccountKey(credential.Actor)
	peerKey, peerErr := moderationAccountKey(peer)
	if actorErr != nil || peerErr != nil {
		return PrivatePairReadEvidence{}, moderation.ErrAuditDenied
	}
	a, b := p.owner.sessions.rows[callerKey], p.owner.sessions.rows[peerKey]
	pair := p.state.blocks.pair
	row, present := p.owner.moderation.rows[pair]
	if present && (row.Pair != pair || row.Revision == 0 || row.First.Revision > row.Revision || row.Second.Revision != row.Revision-row.First.Revision) {
		return PrivatePairReadEvidence{}, moderation.ErrUnavailable
	}
	if row.First.Blocked || row.Second.Blocked {
		return PrivatePairReadEvidence{}, moderation.ErrAuditDenied
	}
	if err := p.owner.checkLocalBlockCallerLocked(ctx, fence); err != nil {
		return PrivatePairReadEvidence{}, err
	}
	if !privatePairPeerEligible(b, p.state.blocks.lastWall) {
		return PrivatePairReadEvidence{}, moderation.ErrAuditDenied
	}
	return PrivatePairReadEvidence{state: p.state, credential: credential, locator: p.state.locator, peer: peer, peerGeneration: b.generation,
		callerBan: a.banRevision, peerBan: b.banRevision, grant: p.state.grants[i].version, moderation: row.Revision}, nil
}

func privatePairPeerEligible(row sessionAuthorityRow, now time.Time) bool {
	if row.generation == 0 || row.banRevision == 0 {
		return false
	}
	switch row.ban {
	case session.BanAbsent:
		return row.banExpires.IsZero()
	case session.BanTimed:
		return !row.banExpires.IsZero() && !now.Before(row.banExpires)
	default:
		return false
	}
}
