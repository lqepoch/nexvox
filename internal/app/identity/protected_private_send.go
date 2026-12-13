package identity

import (
	"context"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// PrivateSendSession seals fresh admission for one exact actor and pair, not a private-send grant.
// PrivateSendSession 封存确切主体及配对的新鲜准入，不代表私信发送授权。
type PrivateSendSession struct {
	session sealedSendSession
	pair    channel.PrivatePair
	sender  channel.PrivateParticipant
}

// PrivateSendFence refreshes the opaque session of an exact member of the caller-verified pair.
// The recipient, directional permission and both block rows still need transactional validation.
// PrivateSendFence 刷新调用方已验证的配对中确切成员的不透明会话。
// 仍须在事务内核验接收账户、方向性授权及双边屏蔽记录。
func (r SessionReference) PrivateSendFence(ctx context.Context, pair channel.PrivatePair) (PrivateSendSession, error) {
	if r.owner == nil || !pair.Valid() || pair.Tenant() != r.issued.Actor.Tenant {
		return PrivateSendSession{}, ErrUnauthenticated
	}
	sender, err := channel.NewPrivateParticipant(r.issued.Actor.Tenant, r.issued.Actor.Account.String())
	if _, present := pair.Other(sender); err != nil || !present {
		return PrivateSendSession{}, ErrUnauthenticated
	}
	sealed, err := r.sealCurrentSend(ctx)
	if err != nil {
		return PrivateSendSession{}, err
	}
	return PrivateSendSession{session: sealed, pair: pair, sender: sender}, nil
}

// StorageSnapshot exposes the conditional-read keys only for the original pair and direction.
// StorageSnapshot 仅为原始配对及方向公开条件读取键。
func (s PrivateSendSession) StorageSnapshot(pair channel.PrivatePair, sender channel.PrivateParticipant) (SealedSessionLookup, IssuedSession, time.Time, bool) {
	if !s.session.valid || pair != s.pair || sender != s.sender {
		return SealedSessionLookup{}, IssuedSession{}, time.Time{}, false
	}
	return s.session.lookup, s.session.issued, s.session.deadline, true
}

// String protects the session proof from logs.
// String 防止会话证明进入日志。
func (s PrivateSendSession) String() string { return "[redacted private send session]" }

// GoString protects the session proof from Go-syntax diagnostics.
// GoString 防止会话证明进入 Go 语法诊断输出。
func (s PrivateSendSession) GoString() string { return s.String() }
