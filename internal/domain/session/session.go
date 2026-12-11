// Package session checks local chat session lifetime independently of token or game transport.
// Package session 独立于令牌机制和游戏传输协议，校验本地聊天会话的有效期。
package session

import (
	"errors"
	"time"
)

var (
	// ErrInvalidExpiry indicates missing session expiry.
	// ErrInvalidExpiry 表示缺少会话到期时间。
	ErrInvalidExpiry = errors.New("session expiry is required")

	// ErrInvalidGeneration indicates an uninitialized revocation generation.
	// ErrInvalidGeneration 表示撤销代次尚未初始化。
	ErrInvalidGeneration = errors.New("session generation is required")

	// ErrInvalidClock indicates missing evaluation time.
	// ErrInvalidClock 表示缺少校验时刻。
	ErrInvalidClock = errors.New("session evaluation time is required")

	// ErrExpired indicates evaluation at or after the expiry instant.
	// ErrExpired 表示校验时刻已达到或超过到期时间。
	ErrExpired = errors.New("session expired")

	// ErrGenerationMismatch indicates the session and current authority generations differ.
	// ErrGenerationMismatch 表示会话记录的代次与当前权威代次不一致。
	ErrGenerationMismatch = errors.New("session generation mismatch")
)

// Generation is a local revocation counter; zero denotes unavailable state.
// Generation 是本地撤销计数器；零表示状态不可用。
type Generation uint64

// Session is an immutable local chat session lifetime, not a credential.
// Session 是不可变的本地聊天会话有效期记录，不是凭据。
type Session struct {
	expiresAt  time.Time
	generation Generation
}

// New records the expiry and generation from a trusted issuance path.
// New 记录可信签发流程提供的到期时间与撤销代次。
func New(expiresAt time.Time, generation Generation) (Session, error) {
	if expiresAt.IsZero() {
		return Session{}, ErrInvalidExpiry
	}
	if generation == 0 {
		return Session{}, ErrInvalidGeneration
	}
	return Session{expiresAt: expiresAt.UTC(), generation: generation}, nil
}

// ExpiresAt returns the exclusive expiry instant in UTC.
// ExpiresAt 返回 UTC 到期时刻；到达该时刻即失效。
func (s Session) ExpiresAt() time.Time { return s.expiresAt }

// Generation returns the local revocation counter recorded at issuance.
// Generation 返回签发时记录的本地撤销计数器。
func (s Session) Generation() Generation { return s.generation }

// Check requires an explicit time and trusted current generation. It does not verify token or actor identity.
// Check 要求传入明确的校验时刻和可信的当前代次，不校验令牌或主体身份。
func (s Session) Check(now time.Time, current Generation) error {
	switch {
	case s.expiresAt.IsZero():
		return ErrInvalidExpiry
	case s.generation == 0 || current == 0:
		return ErrInvalidGeneration
	case now.IsZero():
		return ErrInvalidClock
	case !now.Before(s.expiresAt):
		return ErrExpired
	case current != s.generation:
		return ErrGenerationMismatch
	default:
		return nil
	}
}
