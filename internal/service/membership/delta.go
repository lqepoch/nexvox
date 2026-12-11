// Package membership applies bounded batches of authoritative channel membership changes.
// membership 包应用有界批量的权威频道成员变更。
package membership

import (
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

var (
	// ErrInvalid identifies a malformed or oversized delta.
	// ErrInvalid 表示增量格式错误或超出上限。
	ErrInvalid = errors.New("invalid membership delta")
	// ErrDenied conceals unauthorized and inaccessible membership scopes.
	// ErrDenied 隐藏未授权和不可访问的成员作用域。
	ErrDenied = errors.New("membership delta denied")
	// ErrStale identifies a revision conflict after current authority has been confirmed.
	// ErrStale 表示确认当前权限后的版本冲突。
	ErrStale = errors.New("membership revision conflict")
	// ErrUnconfirmed means a safe acceptance outcome could not be established.
	// ErrUnconfirmed 表示未能安全确认接收结果。
	ErrUnconfirmed = errors.New("membership delta unconfirmed")
)

// ServerBinding comes from trusted game-server authentication, never a delta payload.
// ServerBinding 来自可信游戏服务器认证，绝不能来自增量载荷。
type ServerBinding struct {
	ServerID   string
	Tenant     channel.TenantID
	World      channel.WorldID
	Generation uint64
}

// Change sets one player's membership in an exact channel. Removal is a tombstone.
// Change 设置玩家在确切频道中的成员状态。移除会保留墓碑记录。
type Change struct {
	Route    channel.WorldChannelKey
	PlayerID string
	Present  bool
}

// Delta changes a single channel at an exact predecessor revision.
// Zero expects an initialized empty channel with no previous membership mutations.
// Delta 在确切前序版本上变更单个频道。零表示已初始化且从未变更成员的空频道。
type Delta struct {
	Route    channel.WorldChannelKey
	Expected uint64
	Changes  []Change
}

// Committer atomically checks current server generation and authority for the route,
// compares Expected, writes all changes (including removal tombstones), and advances
// the revision to the supplied value. It must not reveal conflicts before checking
// authority or return raw errors to callers. It must respect context deadlines.
// Committer 原子校验当前服务器代次和频道权限、比较 Expected、写入所有变更（含移除墓碑）并推进版本。
// 不得在校验权限前公开冲突或返回原始错误；必须遵守上下文时限。
type Committer interface {
	ApplyMembership(context.Context, ServerBinding, Delta, uint64) error
}

// Service validates a delta and invokes exactly one authorized commit; no retries.
// Service 校验增量并调用一次授权提交，不自动重试。
type Service struct {
	commit     Committer
	maxChanges int
	timeout    time.Duration
}

// New requires explicit finite budgets and an atomic authority/write port.
// New 要求明确的有限预算及原子权限校验与写入端口。
func New(commit Committer, maxChanges int, timeout time.Duration) (*Service, error) {
	if commit == nil || maxChanges < 1 || maxChanges > 50 || timeout <= 0 || timeout > 5*time.Second {
		return nil, ErrInvalid
	}
	return &Service{commit, maxChanges, timeout}, nil
}

// Apply submits a validated single-channel version change or returns a scrubbed error.
// Apply 提交经过校验的单频道版本变更，或返回已脱敏的错误。
func (s *Service) Apply(ctx context.Context, actor ServerBinding, d Delta) (uint64, error) {
	if s == nil || s.commit == nil || ctx == nil || ctx.Err() != nil {
		return 0, ErrUnconfirmed
	}
	// Do not inspect mutation details when a caller cannot own the scope.
	// 当调用方无权控制该作用域时，不检查变更细节。
	if _, err := message.ParseID(actor.ServerID); err != nil || actor.Generation == 0 || !d.Route.Valid() ||
		actor.Tenant != d.Route.Tenant() || actor.World != d.Route.World() {
		return 0, ErrDenied
	}
	if len(d.Changes) < 1 || len(d.Changes) > s.maxChanges || d.Expected == math.MaxUint64 {
		return 0, ErrInvalid
	}
	d.Changes = slices.Clone(d.Changes)
	seen := make(map[string]struct{}, len(d.Changes))
	for _, change := range d.Changes {
		if change.Route != d.Route {
			return 0, ErrInvalid
		}
		if _, err := message.ParseID(change.PlayerID); err != nil {
			return 0, ErrInvalid
		}
		if _, dup := seen[change.PlayerID]; dup {
			return 0, ErrInvalid
		}
		seen[change.PlayerID] = struct{}{}
	}
	op, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	next := d.Expected + 1
	err := s.commit.ApplyMembership(op, actor, d, next)
	if op.Err() != nil {
		return 0, ErrUnconfirmed
	}
	switch {
	case err == nil:
		return next, nil
	case errors.Is(err, ErrDenied):
		return 0, ErrDenied
	case errors.Is(err, ErrStale):
		return 0, ErrStale
	default:
		return 0, ErrUnconfirmed
	}
}
