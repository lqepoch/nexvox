package memory

import (
	"context"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/session"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

// LocalBlockAccount identifies one independently provisioned local account.
// LocalBlockAccount 标识一个独立配置的本地账户。
type LocalBlockAccount[P GenerationPrincipal] struct{ Principal P }

// LocalBlockCredential is populated by trusted ingress, not request input.
// LocalBlockCredential 由可信入口提供，不来自请求输入。
type LocalBlockCredential struct {
	Actor      moderation.Principal
	Generation session.Generation
	ExpiresAt  time.Time
}

// OwnBlock reveals an active caller-owned edge only.
// OwnBlock 只公开调用者拥有且生效的关系。
type OwnBlock struct {
	Peer     moderation.SubjectID
	Revision uint64
}

type localBlockProfile struct {
	accounts [2]moderation.Principal
	pair     moderation.Pair
	lastWall time.Time // Protected by the existing owner gate. 由现有权威锁保护。
}

func (p *localBlockProfile) peer(actor moderation.Principal) (moderation.Principal, bool) {
	switch actor {
	case p.accounts[0]:
		return p.accounts[1], true
	case p.accounts[1]:
		return p.accounts[0], true
	default:
		return moderation.Principal{}, false
	}
}

type localBlockContextKey struct{}
type localBlockFence struct {
	profile    *localBlockProfile
	credential LocalBlockCredential
}

// LocalOwnBlocks is a two-account opt-in view of the existing audited owner.
// LocalOwnBlocks 是现有审计权威的双账户显式启用视图。
// It owns no other store and does not affect any chat or transport.
// 它不持有其他存储，也不影响任何聊天或传输。
type LocalOwnBlocks[P GenerationPrincipal] struct {
	owner   *AuditedModeration[P]
	profile *localBlockProfile
}

// EnableLocalOwnBlocks provisions a fresh local owner, not an account or ban updater.
// EnableLocalOwnBlocks 配置全新的本地权威，不更新账户或封禁。
// Both accounts begin at generation 1 with an explicit absent ban and exactly four directional grants.
// 两个账户均始于代次 1、显式无封禁以及恰好四条方向性授权。
func (a *AuditedModeration[P]) EnableLocalOwnBlocks(ctx context.Context, accounts [2]LocalBlockAccount[P]) (*LocalOwnBlocks[P], error) {
	if a == nil || ctx == nil {
		return nil, moderation.ErrInvalid
	}
	var keys [2]sessionAuthorityKey
	profile := &localBlockProfile{}
	for i, account := range accounts {
		key, err := generationKey(account.Principal)
		if err != nil {
			return nil, moderation.ErrInvalid
		}
		subject, err := moderation.ParseSubjectID(key.user.String())
		if err != nil {
			return nil, moderation.ErrInvalid
		}
		keys[i] = key
		profile.accounts[i] = moderation.Principal{Tenant: key.tenant, Subject: subject}
	}
	pair, err := moderation.PairFor(profile.accounts[0], profile.accounts[1])
	if err != nil {
		return nil, moderation.ErrInvalid
	}
	profile.pair = pair
	op, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()
	if err := a.moderation.lock(op); err != nil {
		return nil, moderation.ErrUnavailable
	}
	defer a.moderation.unlock()
	// Provision both accounts and the four grants with room for the first atomic mutation.
	// 同时配置两个账户和四项授权，并为首次原子变更保留空间。
	if a.ownBlocks != nil || a.usedLocked() != 0 || a.capacity < 9 || !localBlockCurrent(op, time.Now()) {
		return nil, moderation.ErrUnavailable
	}
	for i, key := range keys {
		a.sessions.rows[key] = sessionAuthorityRow{generation: 1, banRevision: 1, ban: session.BanAbsent}
		actor, peer := profile.accounts[i], profile.accounts[1-i]
		for _, action := range []moderation.Change{moderation.Block, moderation.Unblock} {
			a.grants[auditGrantKey{actor, peer, action}] = auditGrant{version: 1, allowed: true}
		}
	}
	a.ownBlocks = profile
	return &LocalOwnBlocks[P]{owner: a, profile: profile}, nil
}

// Apply changes only the verified caller's edge, using the existing atomic audited commit.
// Apply 仅修改已验证调用者的关系，沿用现有原子审计提交。
func (l *LocalOwnBlocks[P]) Apply(ctx context.Context, credential LocalBlockCredential, peer moderation.Principal, command moderation.AuditedCommand) (uint64, error) {
	if l == nil || l.profile == nil || l.owner == nil || ctx == nil || ctx.Err() != nil {
		return 0, moderation.ErrUnavailable
	}
	expected, known := l.profile.peer(credential.Actor)
	if !known || peer != expected || (command.Mutation.Change != moderation.Block && command.Mutation.Change != moderation.Unblock) {
		return 0, moderation.ErrAuditDenied
	}
	if credential.Generation == 0 || !credential.ExpiresAt.After(time.Now()) {
		return 0, moderation.ErrAuditDenied
	}
	op, cancel := context.WithTimeout(ctx, l.owner.timeout)
	defer cancel()
	protected := context.WithValue(op, localBlockContextKey{}, localBlockFence{l.profile, credential})
	result, err := l.owner.Apply(protected, moderation.AuditBinding{
		Actor: credential.Actor, Peer: peer, Generation: uint64(credential.Generation), GrantRevision: 1,
	}, command)
	if err != nil {
		return 0, err
	}
	now := time.Now()
	if !localBlockCurrent(op, now) || !credential.ExpiresAt.After(now) {
		// A stale return does not imply the already confirmed mutation rolled back.
		// 迟到返回不表示已确认变更被撤销。
		return 0, moderation.ErrUnavailable
	}
	return result, nil
}

// List returns only the caller's outgoing active block, if any, under the same gate.
// List 在同一把锁下仅返回调用者生效的主动拉黑关系（如有）。
func (l *LocalOwnBlocks[P]) List(ctx context.Context, credential LocalBlockCredential) ([]OwnBlock, error) {
	if l == nil || l.profile == nil || l.owner == nil || ctx == nil || ctx.Err() != nil {
		return nil, moderation.ErrUnavailable
	}
	peer, known := l.profile.peer(credential.Actor)
	if !known {
		return nil, moderation.ErrAuditDenied
	}
	op, cancel := context.WithTimeout(ctx, l.owner.timeout)
	defer cancel()
	if err := l.owner.moderation.lock(op); err != nil {
		return nil, moderation.ErrUnavailable
	}
	defer l.owner.moderation.unlock()
	if err := l.owner.checkLocalBlockCallerLocked(op, localBlockFence{l.profile, credential}); err != nil {
		return nil, err
	}
	row := l.owner.moderation.rows[l.profile.pair]
	edge := row.First
	if credential.Actor.Subject == l.profile.pair.Second() {
		edge = row.Second
	}
	if err := l.owner.checkLocalBlockCallerLocked(op, localBlockFence{l.profile, credential}); err != nil {
		return nil, err
	}
	if !edge.Blocked {
		return []OwnBlock{}, nil
	}
	return []OwnBlock{{Peer: peer.Subject, Revision: edge.Revision}}, nil
}

func localBlockCurrent(ctx context.Context, now time.Time) bool {
	deadline, bounded := ctx.Deadline()
	return bounded && ctx.Err() == nil && now.Before(deadline)
}

func (a *AuditedModeration[P]) checkLocalBlockMutationLocked(ctx context.Context, binding moderation.AuditBinding, action moderation.Change) error {
	if a.ownBlocks == nil {
		return nil
	}
	fence, ok := ctx.Value(localBlockContextKey{}).(localBlockFence)
	if !ok || fence.profile != a.ownBlocks || fence.credential.Actor != binding.Actor ||
		uint64(fence.credential.Generation) != binding.Generation || (action != moderation.Block && action != moderation.Unblock) {
		return moderation.ErrAuditDenied
	}
	peer, known := fence.profile.peer(binding.Actor)
	if !known || peer != binding.Peer {
		return moderation.ErrAuditDenied
	}
	return a.checkLocalBlockCallerLocked(ctx, fence)
}

func (a *AuditedModeration[P]) checkLocalBlockCallerLocked(ctx context.Context, fence localBlockFence) error {
	now := time.Now()
	if !localBlockCurrent(ctx, now) {
		return moderation.ErrUnavailable
	}
	if a.ownBlocks == nil || a.ownBlocks != fence.profile {
		return moderation.ErrAuditDenied
	}
	// Reject a regressed wall clock rather than reviving elapsed credentials or bans.
	// 墙钟回拨时拒绝操作，不恢复已经到期的凭据或封禁。
	wall := now.UTC()
	if wall.Before(fence.profile.lastWall) {
		return moderation.ErrUnavailable
	}
	fence.profile.lastWall = wall
	key, err := moderationAccountKey(fence.credential.Actor)
	row := a.sessions.rows[key]
	if err != nil || fence.credential.Generation == 0 ||
		row.generation != fence.credential.Generation || !fence.credential.ExpiresAt.After(wall) || row.banRevision == 0 {
		return moderation.ErrAuditDenied
	}
	switch row.ban {
	case session.BanAbsent:
		if row.banExpires.IsZero() {
			return nil
		}
	case session.BanTimed:
		if !row.banExpires.IsZero() && !wall.Before(row.banExpires) {
			return nil
		}
	}
	return moderation.ErrAuditDenied
}
