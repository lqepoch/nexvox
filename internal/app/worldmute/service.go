// Package worldmute owns opt-in timed publish admission for one local World player.
// worldmute 包管理一个本地世界玩家的可选限时发布准入。
package worldmute

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

var (
	ErrInvalid     = errors.New("invalid world mute request")
	ErrDenied      = errors.New("world mute operation not authorized")
	ErrConflict    = errors.New("world mute command or revision conflict")
	ErrUnavailable = errors.New("world mute operation unavailable")
)

// Operator is a verified moderator on one exact route, not a request field.
// Operator 是经验证且绑定确切路由的审核员，不是请求字段。
type Operator struct {
	Route     channel.WorldChannelKey
	ID        message.ID
	ExpiresAt time.Time
}

// Command requests one bounded timed mute at an exact revision.
// Command 请求在确切版本上执行一次有界限时禁言。
type Command struct {
	Route       channel.WorldChannelKey
	Target, Key message.ID
	Expected    uint64
	Duration    time.Duration
}

// ClearCommand requests explicit clearing at an exact revision, not a zero-duration mute.
// ClearCommand 请求在确切版本显式解除禁言，而不是执行零时长禁言。
type ClearCommand struct {
	Route       channel.WorldChannelKey
	Target, Key message.ID
	Expected    uint64
}

// Receipt exposes only the confirmed change revision and exclusive expiry.
// Receipt 仅公开变更的已确认版本和排他到期时刻。
type Receipt struct {
	Revision uint64    `json:"revision"`
	Until    time.Time `json:"mutedUntil"`
}

// Config pins the exact local World, target and independently verified operator.
// Config 固定确切的本地世界、目标和独立验证的审核员。
type Config struct {
	Route            channel.WorldChannelKey
	Target, Operator message.ID
	Timeout          time.Duration
	Now              func() time.Time // Trusted, prompt clock; 可信并快速返回的时钟。
}

type operation uint8

const (
	applyMute operation = iota + 1
	clearMute
)

type outcome struct {
	action   operation
	expected uint64
	duration time.Duration
	result   Receipt
}

// Service is one volatile local owner; receipt and sanitized audit facts share
// the same entry and commit with the current mute state.
// Service 是单一本地易失权威；回执与脱敏审计事实共用记录，并与当前禁言状态一同提交。
type Service struct {
	cfg      Config
	gate     chan struct{}
	observed time.Time
	state    Receipt
	records  map[[sha256.Size]byte]outcome
}

// New configures a bounded opt-in local authority, not a production provider.
// New 配置有界的可选本地权威，不是生产提供商。
func New(cfg Config) (*Service, error) {
	if !cfg.Route.Valid() || cfg.Target.String() == "" || cfg.Operator.String() == "" ||
		cfg.Target == cfg.Operator || cfg.Now == nil || cfg.Timeout <= 0 || cfg.Timeout > 5*time.Second {
		return nil, ErrInvalid
	}
	return &Service{cfg: cfg, gate: make(chan struct{}, 1), records: make(map[[sha256.Size]byte]outcome)}, nil
}

func (s *Service) begin(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if s == nil || s.cfg.Now == nil || ctx == nil || ctx.Err() != nil {
		return nil, nil, ErrUnavailable
	}
	op, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
	select {
	case <-op.Done():
		cancel()
		return nil, nil, ErrUnavailable
	case s.gate <- struct{}{}:
		return op, func() { <-s.gate; cancel() }, nil
	}
}

func (s *Service) current(ctx context.Context) (time.Time, bool) {
	deadline, ok := ctx.Deadline()
	now := s.cfg.Now().UTC()
	if !ok || ctx.Err() != nil || !time.Now().Before(deadline) || now.IsZero() || now.Before(s.observed) {
		return time.Time{}, false
	}
	s.observed = now
	return now, true
}

// Apply records a timed mute only for the exact independently approved operator.
// Apply 只允许独立批准的确切审核员记录限时禁言。
func (s *Service) Apply(ctx context.Context, operator Operator, cmd Command) (Receipt, error) {
	return s.change(ctx, operator, cmd, applyMute)
}

// Clear records an explicit unmuted state. Exact replay returns only the historical revision.
// Clear 记录显式解除禁言状态；完全相同的重放只返回历史版本。
func (s *Service) Clear(ctx context.Context, operator Operator, cmd ClearCommand) (uint64, error) {
	result, err := s.change(ctx, operator, Command{Route: cmd.Route, Target: cmd.Target, Key: cmd.Key, Expected: cmd.Expected}, clearMute)
	return result.Revision, err
}

func (s *Service) change(ctx context.Context, operator Operator, cmd Command, action operation) (Receipt, error) {
	op, done, err := s.begin(ctx)
	if err != nil {
		return Receipt{}, err
	}
	defer done()
	now, ok := s.current(op)
	if !ok {
		return Receipt{}, ErrUnavailable
	}
	if operator.ID != s.cfg.Operator || operator.Route != s.cfg.Route || cmd.Route != s.cfg.Route ||
		cmd.Target != s.cfg.Target || !operator.ExpiresAt.After(now) {
		return Receipt{}, ErrDenied
	}
	if cmd.Key.String() == "" || cmd.Expected == math.MaxUint64 {
		return Receipt{}, ErrInvalid
	}
	switch action {
	case applyMute:
		if cmd.Duration < time.Second || cmd.Duration > time.Hour || cmd.Duration%time.Second != 0 {
			return Receipt{}, ErrInvalid
		}
	case clearMute:
		if cmd.Duration != 0 {
			return Receipt{}, ErrInvalid
		}
	default:
		return Receipt{}, ErrInvalid
	}
	key := sha256.Sum256([]byte(cmd.Key.String()))
	if prior, exists := s.records[key]; exists {
		now, ok := s.current(op)
		if !ok {
			return Receipt{}, ErrUnavailable
		}
		if !operator.ExpiresAt.After(now) {
			return Receipt{}, ErrDenied
		}
		if prior.action != action || prior.expected != cmd.Expected || prior.duration != cmd.Duration {
			return Receipt{}, ErrConflict
		}
		return prior.result, nil
	}
	if cmd.Expected != s.state.Revision {
		return Receipt{}, ErrConflict
	}
	if len(s.records) >= 128 {
		return Receipt{}, ErrUnavailable
	}
	// The same local lock orders the audit receipt, revision and current expiry.
	// 同一本地锁协调审计回执、版本及当前到期时刻的顺序。
	now, ok = s.current(op)
	if !ok {
		return Receipt{}, ErrUnavailable
	}
	if !operator.ExpiresAt.After(now) {
		return Receipt{}, ErrDenied
	}
	next := Receipt{Revision: s.state.Revision + 1}
	if action == applyMute {
		next.Until = now.Add(cmd.Duration)
	}
	s.records[key] = outcome{action: action, expected: cmd.Expected, duration: cmd.Duration, result: next}
	s.state = next
	return next, nil
}

// CheckPublish denies only fresh publication admission for the exact muted player.
// CheckPublish 仅拒绝确切被禁言玩家的新发布准入。
func (s *Service) CheckPublish(ctx context.Context, route channel.WorldChannelKey, actor message.ID) error {
	if s == nil {
		return ErrUnavailable
	}
	if route != s.cfg.Route || actor != s.cfg.Target {
		return nil
	}
	op, done, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer done()
	now, ok := s.current(op)
	if !ok {
		return ErrUnavailable
	}
	if now.Before(s.state.Until) {
		return ErrDenied
	}
	return nil
}
