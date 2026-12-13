package identity

import (
	"context"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// WorldSendSession seals the session facts that must remain true at a World write.
// It does not confer channel permission or indicate successful message acceptance.
// WorldSendSession 封存世界频道写入时必须仍然成立的会话事实。
// 它不授予频道权限，也不表示消息已接收。
type WorldSendSession struct{ sealed sealedSendSession }

type sealedSendSession struct {
	lookup   SealedSessionLookup
	issued   IssuedSession
	deadline time.Time
	valid    bool
}

// WorldSendFence refreshes the exact sealed session and checks its tenant and world.
// The writer must enforce the snapshot in its transaction and check channel policy separately.
// WorldSendFence 刷新确切的密封会话，并检查其租户及世界。
// 写入器须在事务内强制校验此快照，另行判断频道策略。
func (r SessionReference) WorldSendFence(ctx context.Context, route channel.WorldChannelKey) (WorldSendSession, error) {
	if !route.Valid() {
		return WorldSendSession{}, ErrUnauthenticated
	}
	if r.owner == nil || route.Tenant() != r.issued.Actor.Tenant || route.World() != r.issued.Actor.World {
		return WorldSendSession{}, ErrUnauthenticated
	}
	sealed, err := r.sealCurrentSession(ctx)
	if err != nil {
		return WorldSendSession{}, err
	}
	return WorldSendSession{sealed: sealed}, nil
}

func (r SessionReference) sealCurrentSession(ctx context.Context) (sealedSendSession, error) {
	active, err := r.Revalidate(ctx)
	if err != nil {
		return sealedSendSession{}, err
	}
	return sealedSendSession{
		lookup:   SealedSessionLookup{digest: r.digest, tenant: active.Actor.Tenant, account: active.Actor.Account},
		issued:   r.issued,
		deadline: active.ExpiresAt,
		valid:    true,
	}, nil
}

// StorageSnapshot projects the immutable exact row and effective deadline for a conditional write.
// StorageSnapshot 为条件写入提供不可变的确切签发行与实际时限。
func (s WorldSendSession) StorageSnapshot() (SealedSessionLookup, IssuedSession, time.Time, bool) {
	return s.sealed.lookup, s.sealed.issued, s.sealed.deadline, s.sealed.valid
}

// String redacts the session proof from ordinary logs.
// String 在普通日志中脱敏会话证明。
func (s WorldSendSession) String() string { return "[redacted world send session]" }

// GoString redacts the session proof in Go-syntax diagnostics.
// GoString 在 Go 语法诊断输出中脱敏会话证明。
func (s WorldSendSession) GoString() string { return s.String() }
