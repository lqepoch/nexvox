package memory

import (
	"context"
	"crypto/rand"
	"math"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/domain/session"
	"github.com/lqepoch/nexvox/internal/service/moderation"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

const (
	privateSendGrantSlots = 2
	privateSendRowSlots   = 4
	maxLocalPrivateSends  = 128
	privateSendLifetime   = time.Second
)

type privatePairSendState struct {
	profile       *localBlockProfile
	grants        [2]auditGrant
	limit         int
	rows          map[[32]byte]privatePairAccepted
	order         [][32]byte
	hiddenThrough int
}

type privatePairAccepted struct {
	request privatemessage.Request
	receipt privatemessage.Receipt
	intent  privatePairIntent
}

type privatePairIntent struct {
	recipient channel.PrivateParticipant
	messageID message.ID
}

// PrivatePairSend is optional, volatile acceptance to the owner's one trusted pair.
// PrivatePairSend 可选地将消息接收进所有者的唯一可信配对；状态易失。
// This owner does not release message bodies or dispatch intents to any transport.
// 此所有者不向任何传输层发布正文或分发意图。
type PrivatePairSend[P GenerationPrincipal] struct {
	owner *AuditedModeration[P]
	state *privatePairSendState
}

// EnablePrivatePairSend reserves a finite budget and independent directional send grants.
// EnablePrivatePairSend 预留有限预算及彼此独立的方向性发送授权。
// Grants follow bootstrap account order; no read grant or online receiver is required.
// 授权按启动账户顺序指定；不要求读取授权或接收方在线。
func (l *LocalOwnBlocks[P]) EnablePrivatePairSend(ctx context.Context, allowed [2]bool, limit int) (*PrivatePairSend[P], error) {
	if l == nil || l.owner == nil || l.profile == nil || ctx == nil {
		return nil, moderation.ErrUnavailable
	}
	if (!allowed[0] && !allowed[1]) || limit < 1 || limit > maxLocalPrivateSends || l.owner.timeout > 3*time.Second {
		return nil, moderation.ErrInvalid
	}
	op, cancel := context.WithTimeout(ctx, l.owner.timeout)
	defer cancel()
	a := l.owner
	if err := a.moderation.lock(op); err != nil {
		return nil, moderation.ErrUnavailable
	}
	defer a.moderation.unlock()
	// Leave room for a separate first moderation event despite filling the send store.
	// 分配发送存储后仍保留首次独立审核事件所需容量。
	if a.ownBlocks != l.profile || a.privateSend != nil || a.capacity-a.usedLocked() < privateSendGrantSlots+privateSendRowSlots*limit+3 || !localBlockCurrent(op, time.Now()) {
		return nil, moderation.ErrUnavailable
	}
	s := &privatePairSendState{profile: l.profile, grants: [2]auditGrant{{version: 1, allowed: allowed[0]}, {version: 1, allowed: allowed[1]}},
		limit: limit, rows: make(map[[32]byte]privatePairAccepted, limit), order: make([][32]byte, 0, limit)}
	a.privateSend = s
	return &PrivatePairSend[P]{owner: a, state: s}, nil
}

// ChangeSendGrant provisions a trusted directional grant with a monotonic version.
// ChangeSendGrant 以单调版本配置可信方向性授权。
func (p *PrivatePairSend[P]) ChangeSendGrant(ctx context.Context, actor moderation.Principal, expected uint64, allow bool) (uint64, error) {
	op, unlock, err := p.lock(ctx)
	if err != nil {
		return 0, err
	}
	defer unlock()
	i, known := p.actorIndex(actor)
	if !known {
		return 0, moderation.ErrAuditDenied
	}
	if expected == math.MaxUint64 || p.state.grants[i].version != expected {
		return 0, moderation.ErrConflict
	}
	if !localBlockCurrent(op, time.Now()) {
		return 0, moderation.ErrUnavailable
	}
	p.state.grants[i] = auditGrant{version: expected + 1, allowed: allow}
	return expected + 1, nil
}

// Send accepts for the exact owner-selected counterpart, including when offline.
// Send 仅接收发给所有者选定对方的消息，包括对方离线时。
func (p *PrivatePairSend[P]) Send(ctx context.Context, credential LocalBlockCredential, key message.ID, body string) (privatemessage.Receipt, error) {
	if p == nil || p.state == nil || p.owner == nil {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	attempt, err := p.prepare(credential, key, body)
	if err != nil {
		return privatemessage.Receipt{}, err
	}
	service, err := privatemessage.New(attempt, attempt, time.Now, p.owner.timeout)
	if err != nil {
		return privatemessage.Receipt{}, err
	}
	return service.Send(ctx, attempt.request)
}

type pairSendSnapshot struct {
	peerGen                               session.Generation
	callerBan, peerBan, grant, moderation uint64
}

type pairSendAttempt[P GenerationPrincipal] struct {
	pair       *PrivatePairSend[P]
	credential LocalBlockCredential
	request    privatemessage.Request
	fenceID    message.ID
	messageID  message.ID
	grant      privatemessage.Grant
	snapshot   pairSendSnapshot
}

func (p *PrivatePairSend[P]) prepare(credential LocalBlockCredential, key message.ID, body string) (*pairSendAttempt[P], error) {
	peer, known := p.state.profile.peer(credential.Actor)
	if !known {
		return nil, privatemessage.ErrDenied
	}
	actorID, aErr := channel.NewPrivateParticipant(credential.Actor.Tenant, credential.Actor.Subject.String())
	peerID, pErr := channel.NewPrivateParticipant(peer.Tenant, peer.Subject.String())
	pair, pairErr := channel.NewPrivatePair(actorID, peerID)
	fence, fErr := message.ParseID("pf-" + rand.Text())
	id, idErr := message.ParseID("pm-" + rand.Text())
	if aErr != nil || pErr != nil || pairErr != nil || fErr != nil || idErr != nil {
		return nil, privatemessage.ErrDenied
	}
	return &pairSendAttempt[P]{pair: p, credential: credential, fenceID: fence, messageID: id,
		request: privatemessage.Request{Scope: privatemessage.Scope{Actor: actorID, Peer: peerID, Pair: pair}, RetryKey: key, Body: body}}, nil
}

func (a *pairSendAttempt[P]) CheckSend(ctx context.Context, scope privatemessage.Scope) (privatemessage.Grant, error) {
	op, unlock, err := a.pair.lock(ctx)
	if err != nil {
		return privatemessage.Grant{}, privatemessage.ErrDenied
	}
	defer unlock()
	if scope != a.request.Scope {
		return privatemessage.Grant{}, privatemessage.ErrDenied
	}
	snapshot, wall, err := a.readLocked(op)
	if err != nil {
		return privatemessage.Grant{}, err
	}
	until := wall.Add(privateSendLifetime)
	if a.credential.ExpiresAt.Before(until) {
		until = a.credential.ExpiresAt.UTC()
	}
	a.snapshot = snapshot
	a.grant = privatemessage.Grant{Scope: scope, Allowed: true, ObservedAt: wall, ValidUntil: until, Fence: a.fenceID}
	return a.grant, nil
}

func (a *pairSendAttempt[P]) AppendPrivate(ctx context.Context, record privatemessage.Record) (privatemessage.Receipt, error) {
	if record.Request != a.request || record.Grant != a.grant || !a.grant.Allowed {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	req := record.Request
	key := privateMemoryDigest("nexvox/private-send/key/v1", req.Scope.Actor.Tenant().String(), req.Scope.Actor.Account(), req.Scope.Peer.Account(), req.RetryKey.String())
	content := privateMemoryDigest("nexvox/private-send/content/v1", string(key[:]), req.Body)
	if key != record.Key || content != record.ContentHash {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	req.Body = strings.Clone(req.Body)
	req.Scope = clonePrivateMemoryScope(req.Scope)
	req.RetryKey, _ = message.ParseID(strings.Clone(req.RetryKey.String()))
	row := privatePairAccepted{request: req, receipt: privatemessage.Receipt{Key: key, ContentHash: content, ID: a.messageID},
		intent: privatePairIntent{recipient: req.Scope.Peer, messageID: a.messageID}}

	op, unlock, err := a.pair.lock(ctx)
	if err != nil {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	defer unlock()
	if err := a.confirmLocked(op); err != nil {
		return privatemessage.Receipt{}, err
	}
	store := a.pair.state
	if prior, ok := store.rows[key]; ok {
		conflict := prior.request != req || prior.receipt.ContentHash != content
		if err := a.confirmLocked(op); err != nil {
			return privatemessage.Receipt{}, err
		}
		if conflict {
			return privatemessage.Receipt{}, privatemessage.ErrConflict
		}
		return prior.receipt, nil
	}
	if len(store.rows) != len(store.order) {
		return privatemessage.Receipt{}, privatemessage.ErrUnconfirmed
	}
	if len(store.rows) >= store.limit {
		return privatemessage.Receipt{}, ErrPrivateMemoryFull
	}
	for _, current := range store.rows {
		if current.receipt.ID == row.receipt.ID {
			return privatemessage.Receipt{}, privatemessage.ErrUnconfirmed
		}
	}
	// This final in-gate check is the local acceptance linearization point.
	// 锁内的最终核验是本地接收线性化点。
	if err := a.confirmLocked(op); err != nil {
		return privatemessage.Receipt{}, err
	}
	store.rows[key] = row
	store.order = append(store.order, key)
	return row.receipt, nil
}

func (a *pairSendAttempt[P]) confirmLocked(ctx context.Context) error {
	current, wall, err := a.readLocked(ctx)
	if err != nil || current != a.snapshot || wall.Before(a.grant.ObservedAt) || !wall.Before(a.grant.ValidUntil) {
		return privatemessage.ErrDenied
	}
	return nil
}

func (a *pairSendAttempt[P]) readLocked(ctx context.Context) (pairSendSnapshot, time.Time, error) {
	p := a.pair
	i, known := p.actorIndex(a.credential.Actor)
	if !known || !p.state.grants[i].allowed || p.state.grants[i].version == 0 ||
		p.owner.checkLocalBlockCallerLocked(ctx, localBlockFence{profile: p.state.profile, credential: a.credential}) != nil {
		return pairSendSnapshot{}, time.Time{}, privatemessage.ErrDenied
	}
	wall := p.state.profile.lastWall
	peer := p.state.profile.accounts[1-i]
	callerKey, aErr := moderationAccountKey(a.credential.Actor)
	peerKey, pErr := moderationAccountKey(peer)
	if aErr != nil || pErr != nil {
		return pairSendSnapshot{}, time.Time{}, privatemessage.ErrDenied
	}
	caller, target := p.owner.sessions.rows[callerKey], p.owner.sessions.rows[peerKey]
	pair := p.state.profile.pair
	row, present := p.owner.moderation.rows[pair]
	if (present && (row.Pair != pair || row.Revision == 0 || row.First.Revision > row.Revision || row.Second.Revision != row.Revision-row.First.Revision)) ||
		row.First.Blocked || row.Second.Blocked || !privatePairPeerEligible(target, wall) {
		return pairSendSnapshot{}, time.Time{}, privatemessage.ErrDenied
	}
	inbound := row.First
	if pair.Second() == peer.Subject {
		inbound = row.Second
	}
	if wall.Before(inbound.MutedUntil) {
		return pairSendSnapshot{}, time.Time{}, privatemessage.ErrDenied
	}
	return pairSendSnapshot{peerGen: target.generation, callerBan: caller.banRevision, peerBan: target.banRevision,
		grant: p.state.grants[i].version, moderation: row.Revision}, wall, nil
}

func (p *PrivatePairSend[P]) actorIndex(actor moderation.Principal) (int, bool) {
	for i, participant := range p.state.profile.accounts {
		if actor == participant {
			return i, true
		}
	}
	return 0, false
}

func (p *PrivatePairSend[P]) lock(ctx context.Context) (context.Context, func(), error) {
	if p == nil || p.owner == nil || p.state == nil || ctx == nil || ctx.Err() != nil {
		return nil, nil, moderation.ErrUnavailable
	}
	op, cancel := context.WithTimeout(ctx, p.owner.timeout)
	if err := p.owner.moderation.lock(op); err != nil {
		cancel()
		return nil, nil, moderation.ErrUnavailable
	}
	unlock := func() { p.owner.moderation.unlock(); cancel() }
	if !localBlockCurrent(op, time.Now()) || p.owner.privateSend != p.state || p.owner.ownBlocks != p.state.profile {
		unlock()
		return nil, nil, moderation.ErrUnavailable
	}
	return op, unlock, nil
}
