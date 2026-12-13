package identity

import (
	"context"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// PrivatePairSession seals fresh admission for one exact actor and pair, not a private-send grant.
// PrivatePairSession 封存确切主体及配对的新鲜准入，不代表私信发送授权。
type PrivatePairSession struct {
	session sealedSendSession
	pair    channel.PrivatePair
	sender  channel.PrivateParticipant
}

// PrivatePairFence refreshes the opaque session of an exact member of the caller-verified pair.
// The recipient, directional permission and both block rows still need transactional validation.
// PrivatePairFence 刷新调用方已验证的配对中确切成员的不透明会话。
// 仍须在事务内核验接收账户、方向性授权及双边屏蔽记录。
func (r SessionReference) PrivatePairFence(ctx context.Context, pair channel.PrivatePair) (PrivatePairSession, error) {
	if r.owner == nil || !pair.Valid() || pair.Tenant() != r.issued.Actor.Tenant {
		return PrivatePairSession{}, ErrUnauthenticated
	}
	sender, err := channel.NewPrivateParticipant(r.issued.Actor.Tenant, r.issued.Actor.Account.String())
	if _, present := pair.Other(sender); err != nil || !present {
		return PrivatePairSession{}, ErrUnauthenticated
	}
	sealed, err := r.sealCurrentSession(ctx)
	if err != nil {
		return PrivatePairSession{}, err
	}
	return PrivatePairSession{session: sealed, pair: pair, sender: sender}, nil
}

// StorageSnapshot exposes the conditional-read keys only for the original pair and direction.
// StorageSnapshot 仅为原始配对及方向公开条件读取键。
func (s PrivatePairSession) StorageSnapshot(pair channel.PrivatePair, sender channel.PrivateParticipant) (SealedSessionLookup, IssuedSession, time.Time, bool) {
	if !s.session.valid || pair != s.pair || sender != s.sender {
		return SealedSessionLookup{}, IssuedSession{}, time.Time{}, false
	}
	return s.session.lookup, s.session.issued, s.session.deadline, true
}

// String protects the session proof from logs.
// String 防止会话证明进入日志。
func (s PrivatePairSession) String() string { return "[redacted private pair session]" }

// GoString protects the session proof from Go-syntax diagnostics.
// GoString 防止会话证明进入 Go 语法诊断输出。
func (s PrivatePairSession) GoString() string { return s.String() }

// PrivateDiscoverySession seals the current anchored-profile caller for peer discovery only.
// PrivateDiscoverySession 仅为对端发现封存当前锚定配置的调用方。
type PrivateDiscoverySession struct{ session sealedSendSession }

// PrivateDiscoveryFence rejects non-private owners before resolving any peer.
// The caller must verify the durable private anchor and alias independently.
// PrivateDiscoveryFence 在解析任何对端前拒绝非私有所有者。
// 调用方仍须独立核验持久私有锚及别名。
func (r SessionReference) PrivateDiscoveryFence(ctx context.Context) (PrivateDiscoverySession, error) {
	if ctx == nil || r.owner == nil || r.owner.private == nil {
		return PrivateDiscoverySession{}, ErrUnauthenticated
	}
	sealed, err := r.sealCurrentSession(ctx)
	if err != nil {
		return PrivateDiscoverySession{}, err
	}
	return PrivateDiscoverySession{session: sealed}, nil
}

// StorageSnapshot supplies conditional-read keys, not permission or a private-pair grant.
// StorageSnapshot 提供条件读取键，并不提供权限或私信配对授权。
func (s PrivateDiscoverySession) StorageSnapshot() (SealedSessionLookup, IssuedSession, time.Time, bool) {
	return s.session.lookup, s.session.issued, s.session.deadline, s.session.valid
}

// String redacts the discovery session proof.
// String 隐去对端发现会话证明。
func (s PrivateDiscoverySession) String() string { return "[redacted private discovery session]" }

// GoString redacts the discovery session proof from Go diagnostics.
// GoString 防止 Go 诊断输出泄露对端发现会话证明。
func (s PrivateDiscoverySession) GoString() string { return s.String() }
