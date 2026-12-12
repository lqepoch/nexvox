package trade

import (
	"context"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// HistoryPermit is an opaque observation bound to one owner, credential, route and active revision.
// HistoryPermit 是绑定到单一权限所有者、凭证、路由及活跃版本的不透明观察结果。
// It authorizes neither release on its own nor historical recovery.
// 它既不能单独授权释放结果，也不授权历史恢复。
type HistoryPermit struct {
	owner    *Service
	actor    Player
	key      channel.RoutingKey
	revision uint64
}

// AuthorizeHistory checks independent read permission before accessing short Trade history.
// AuthorizeHistory 在访问短期交易频道历史前检查独立的读取权限。
func (s *Service) AuthorizeHistory(ctx context.Context, actor Player, key channel.RoutingKey) (HistoryPermit, error) {
	return s.checkHistory(ctx, actor, key, nil)
}

// RecheckHistory checks the same credential, route and current revision before releasing a read.
// RecheckHistory 在释放读取结果前检查同一凭证、路由和当前版本。
// The check linearizes against archive, not against a later transport write.
// 此检查与归档有确定顺序，但不与之后的网络写入建立原子关系。
func (s *Service) RecheckHistory(ctx context.Context, actor Player, key channel.RoutingKey, permit HistoryPermit) error {
	_, err := s.checkHistory(ctx, actor, key, &permit)
	return err
}

func (s *Service) checkHistory(ctx context.Context, actor Player, key channel.RoutingKey, permit *HistoryPermit) (HistoryPermit, error) {
	op, cancel, err := s.operationContext(ctx)
	if err != nil {
		return HistoryPermit{}, err
	}
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	if expired(op) {
		return HistoryPermit{}, ErrUnavailable
	}
	now, _ := s.observeLocked()
	def, err := s.authorizeLocked(op, actor, key, history, now)
	if err != nil {
		return HistoryPermit{}, err
	}
	current := HistoryPermit{owner: s, actor: actor, key: key, revision: def.Revision()}
	if permit != nil && *permit != current {
		return HistoryPermit{}, ErrDenied
	}
	return current, nil
}
