package memory

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/domain/session"
)

const maxSessionGenerationKeys = 8192

var (
	// ErrInvalidSessionAuthority rejects invalid authority config, scope, or commands.
	// ErrInvalidSessionAuthority 拒绝无效的权威配置、作用域或命令。
	ErrInvalidSessionAuthority = errors.New("invalid memory session authority request")
	// ErrSessionGenerationMissing means no authority row was explicitly initialized.
	// ErrSessionGenerationMissing 表示尚未显式初始化权威记录。
	ErrSessionGenerationMissing = errors.New("session generation unavailable")
	// ErrSessionGenerationConflict means the expected generation is not current.
	// ErrSessionGenerationConflict 表示预期代次不是当前代次。
	ErrSessionGenerationConflict = errors.New("stale session generation")
	// ErrSessionGenerationFull means a new tombstone cannot be allocated.
	// ErrSessionGenerationFull 表示无法分配新的代次墓碑记录。
	ErrSessionGenerationFull = errors.New("memory session authority capacity exhausted")
	// ErrSessionGenerationExhausted prevents generation wraparound.
	// ErrSessionGenerationExhausted 防止代次整数回绕。
	ErrSessionGenerationExhausted = errors.New("session generation cannot advance")
)

// GenerationPrincipal supplies a tenant-scoped local account from trusted application code.
// GenerationPrincipal 由可信应用代码提供限定租户的本地账户。
type GenerationPrincipal interface {
	Tenant() channel.TenantID
	User() string
}

type sessionAuthorityKey struct {
	tenant channel.TenantID
	user   message.ID
}

type sessionAuthorityRow struct {
	generation  session.Generation
	banRevision uint64
	ban         session.AccountBan
	banExpires  time.Time
}

// SessionGenerationStore is a bounded, process-local authority with permanent in-memory tombstones.
// SessionGenerationStore 是有界进程内权威，不会删除内存中的代次墓碑记录。
// Its type parameter adapts the owning principal type without importing the application layer.
// 类型参数适配拥有方的主体类型，无需导入应用层。
type SessionGenerationStore[P GenerationPrincipal] struct {
	gate     chan struct{}
	capacity int
	freeSlot func() bool // optional, evaluated only while gate is held
	rows     map[sessionAuthorityKey]sessionAuthorityRow
}

// NewSessionGenerationStore requires a hard limit; restart loses every local record.
// NewSessionGenerationStore 要求硬上限，重启将丢失全部本地记录。
func NewSessionGenerationStore[P GenerationPrincipal](maxKeys int) (*SessionGenerationStore[P], error) {
	if maxKeys <= 0 || maxKeys > maxSessionGenerationKeys {
		return nil, ErrInvalidSessionAuthority
	}
	return &SessionGenerationStore[P]{
		gate: make(chan struct{}, 1), capacity: maxKeys, rows: make(map[sessionAuthorityKey]sessionAuthorityRow),
	}, nil
}

// Initialize explicitly allocates a trusted account at generation 1 or returns its retained current value.
// Initialize 显式为可信账户分配代次 1，或返回已保留的当前值。
// Trusted account lifecycle code must authorize allocation; this method cannot authenticate a principal.
// 可信账户生命周期代码必须授权分配；此方法无法认证主体。
func (s *SessionGenerationStore[P]) Initialize(ctx context.Context, principal P) (session.Generation, error) {
	key, err := generationKey(principal)
	if err != nil {
		return 0, err
	}
	if err := s.lockGeneration(ctx); err != nil {
		return 0, err
	}
	defer s.unlockGeneration()
	if current, ok := s.rows[key]; ok {
		return current.generation, nil
	}
	if len(s.rows) >= s.capacity || (s.freeSlot != nil && !s.freeSlot()) {
		return 0, ErrSessionGenerationFull
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	const initial session.Generation = 1
	s.rows[key] = sessionAuthorityRow{generation: initial}
	return initial, nil
}

// CurrentGeneration returns the exact current generation; missing state never auto-initializes.
// CurrentGeneration 返回确切的当前代次；缺失状态不会自动初始化。
func (s *SessionGenerationStore[P]) CurrentGeneration(ctx context.Context, principal P) (session.Generation, error) {
	key, err := generationKey(principal)
	if err != nil {
		return 0, err
	}
	if err := s.lockGeneration(ctx); err != nil {
		return 0, err
	}
	defer s.unlockGeneration()
	current, ok := s.rows[key]
	if !ok {
		return 0, ErrSessionGenerationMissing
	}
	return current.generation, nil
}

// CompareAndAdvance atomically advances an existing row by exactly one generation.
// CompareAndAdvance 将已存在记录原子递增一个代次。
// A conflict returns no current generation or account information.
// 冲突时不返回当前代次或账户信息。
func (s *SessionGenerationStore[P]) CompareAndAdvance(ctx context.Context, principal P, expected session.Generation) (session.Generation, error) {
	key, err := generationKey(principal)
	if err != nil || expected == 0 {
		return 0, ErrInvalidSessionAuthority
	}
	if err := s.lockGeneration(ctx); err != nil {
		return 0, err
	}
	defer s.unlockGeneration()

	current, ok := s.rows[key]
	switch {
	case !ok:
		return 0, ErrSessionGenerationMissing
	case current.generation != expected:
		return 0, ErrSessionGenerationConflict
	case current.generation == math.MaxUint64:
		return 0, ErrSessionGenerationExhausted
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	current.generation++
	s.rows[key] = current
	return current.generation, nil
}

// CurrentAccountBan copies current generation and explicitly provisioned ban
// under the existing gate. Initialization alone does not provision a policy.
// This dormant source does not write, expire, or lift bans.
// CurrentAccountBan 在原有锁内读取当前代次和显式配置的封禁；账户初始化不配置策略。
// 此未挂载来源不写入、不清除到期封禁，也不解除封禁。
func (s *SessionGenerationStore[P]) CurrentAccountBan(ctx context.Context, principal P) (session.AccountBanObservation, error) {
	key, err := generationKey(principal)
	if err != nil {
		return session.AccountBanObservation{}, err
	}
	if err := s.lockGeneration(ctx); err != nil {
		return session.AccountBanObservation{}, err
	}
	defer s.unlockGeneration()
	row, ok := s.rows[key]
	if !ok || row.generation == 0 || row.banRevision == 0 || row.ban < session.BanAbsent || row.ban > session.BanIndefinite ||
		(row.ban == session.BanTimed && row.banExpires.IsZero()) || (row.ban != session.BanTimed && !row.banExpires.IsZero()) {
		return session.AccountBanObservation{}, ErrSessionGenerationMissing
	}
	if err := ctx.Err(); err != nil {
		return session.AccountBanObservation{}, err
	}
	return session.AccountBanObservation{Tenant: key.tenant, Subject: key.user, Generation: row.generation, Revision: row.banRevision,
		Rule: row.ban, ExpiresAt: row.banExpires.UTC(), ObservedAt: time.Now().UTC()}, nil
}

func generationKey[P GenerationPrincipal](p P) (sessionAuthorityKey, error) {
	t := p.Tenant()
	id, err := message.ParseID(p.User())
	if err != nil || t.String() == "" {
		return sessionAuthorityKey{}, ErrInvalidSessionAuthority
	}
	return sessionAuthorityKey{tenant: t, user: id}, nil
}

func (s *SessionGenerationStore[P]) lockGeneration(ctx context.Context) error {
	if ctx == nil || s == nil || s.gate == nil {
		return ErrInvalidSessionAuthority
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case s.gate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			s.unlockGeneration()
			return err
		}
		return nil
	}
}

func (s *SessionGenerationStore[P]) unlockGeneration() { <-s.gate }
