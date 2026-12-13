package identity

import (
	"context"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// WorldHistorySession witnesses the exact issued World viewer session, not permission to read history.
// WorldHistorySession 见证确切的已签发世界频道查看者会话，不授予历史读取权限。
type WorldHistorySession struct {
	route  channel.WorldChannelKey
	sealed sealedSendSession
}

// WorldHistoryFence revalidates a session for one immutable, caller-authorized World target.
// WorldHistoryFence 为调用方授权的单一不可变世界频道目标重新验证会话。
func (r SessionReference) WorldHistoryFence(ctx context.Context, route channel.WorldChannelKey) (WorldHistorySession, error) {
	if !route.Valid() || r.owner == nil || route.Tenant() != r.issued.Actor.Tenant || route.World() != r.issued.Actor.World {
		return WorldHistorySession{}, ErrUnauthenticated
	}
	sealed, err := r.sealCurrentSession(ctx)
	if err != nil {
		return WorldHistorySession{}, err
	}
	return WorldHistorySession{route: route, sealed: sealed}, nil
}

// StorageSnapshot returns facts for an independently checked history transaction.
// StorageSnapshot 返回用于历史读取事务独立校验的事实。
func (s WorldHistorySession) StorageSnapshot(route channel.WorldChannelKey) (SealedSessionLookup, IssuedSession, time.Time, bool) {
	if s.route != route || !s.sealed.valid {
		return SealedSessionLookup{}, IssuedSession{}, time.Time{}, false
	}
	return s.sealed.lookup, s.sealed.issued, s.sealed.deadline, true
}

func (s WorldHistorySession) String() string   { return "[redacted world history session]" }
func (s WorldHistorySession) GoString() string { return s.String() }
