// Package wakeup holds advisory, payload-free local notifications.
// wakeup 包保存无载荷、仅供参考的本地通知。
package wakeup

import (
	"errors"
	"sync"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

var (
	// ErrScope identifies a malformed key or an already registered scope.
	// ErrScope 表示无效键或已注册作用域。
	ErrScope = errors.New("invalid wakeup scope")
	// ErrCapacity means registration was refused without evicting any existing scope.
	// ErrCapacity 表示未驱逐现有作用域，并拒绝新注册。
	ErrCapacity = errors.New("wakeup capacity exhausted")
)

// Scope is an internal exact route and recipient key, not client metadata.
// Scope 是内部确切路由和接收者键，不是客户端元数据。
type Scope struct {
	Route     channel.WorldChannelKey
	Recipient string
}

// Lease is an opaque queue slot incarnation, never an authority grant or wire value.
// Lease 是不透明的队列槽实例，不是授权凭据，也不用于网络传输。
type Lease struct{ scope Scope }

// Result describes local queue behavior, not authorization, delivery, or message existence.
// Result 仅描述本地队列行为，不代表授权、送达或消息存在。
type Result uint8

const (
	// Invalidated means the registration is no longer current or was never owned.
	// Invalidated 表示注册已失效或从未由此队列持有。
	Invalidated Result = iota
	// Queued means one generic hint is pending.
	// Queued 表示有一个通用提示待处理。
	Queued
	// Coalesced means the existing hint was retained without extending its lifetime.
	// Coalesced 表示保留现有提示，不延长其有效期。
	Coalesced
	// ReplacedExpired means a new offer replaced an expired hint.
	// ReplacedExpired 表示新提示替代了过期提示。
	ReplacedExpired
	// Ready means one generic hint was consumed, with no attached metadata.
	// Ready 表示消费一个通用提示，不附带元数据。
	Ready
	// Empty means no hint is pending.
	// Empty 表示没有待处理提示。
	Empty
	// Expired means an aged-out hint was discarded.
	// Expired 表示丢弃已过期的提示。
	Expired
	// ClockLoss means an invalid or reversing time dropped the pending hint.
	// ClockLoss 表示时间无效或倒退，已丢弃待处理提示。
	ClockLoss
)

type slot struct {
	lease   *Lease
	last    time.Time
	pending time.Time
}

// Queue has a bounded registration table and at most one hint per slot.
// Hints are lossy and polling must continue independently. Do not copy the Queue.
// Queue 的注册表有上限，每个槽最多保留一个提示。
// 提示可能丢失，轮询必须独立进行。不得复制 Queue。
type Queue struct {
	mu        sync.Mutex
	lifecycle map[Scope]*slot
	capacity  int
	ttl       time.Duration
}

// New creates a bounded in-process queue with a finite hint lifetime.
// New 创建有界进程内队列，并限制提示生命周期。
func New(capacity int, ttl time.Duration) (*Queue, error) {
	if capacity < 1 || capacity > 1024 || ttl <= 0 || ttl > time.Minute {
		return nil, ErrScope
	}
	return &Queue{lifecycle: make(map[Scope]*slot), capacity: capacity, ttl: ttl}, nil
}

// Register creates a new local scope incarnation. Only a trusted owner calls it;
// it does not check or confer permission. Slots remain charged until invalidated.
// Register 创建新的本地作用域实例，仅可信所有者可调用；它不检查或授予权限。
// 槽在显式失效前始终计入容量。
func (q *Queue) Register(scope Scope) (*Lease, error) {
	if _, err := message.ParseID(scope.Recipient); err != nil || !scope.Route.Valid() {
		return nil, ErrScope
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, exists := q.lifecycle[scope]; exists {
		return nil, ErrScope
	}
	if len(q.lifecycle) >= q.capacity {
		return nil, ErrCapacity
	}
	l := &Lease{scope}
	q.lifecycle[scope] = &slot{lease: l}
	return l, nil
}

// Invalidate atomically drops a pending hint and retires only the exact lease.
// An old owner cannot delete or reopen a replacement registration.
// Invalidate 原子丢弃待处理提示，仅退役确切实例；旧所有者不能删除或重新开放替代注册。
func (q *Queue) Invalidate(l *Lease) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.current(l) == nil {
		return false
	}
	delete(q.lifecycle, l.scope)
	return true
}

// Offer requests one payload-free advisory signal. It never creates a registration.
// Offer 请求一个无载荷的参考信号，绝不创建注册。
func (q *Queue) Offer(l *Lease, now time.Time) Result {
	q.mu.Lock()
	defer q.mu.Unlock()
	s := q.current(l)
	if s == nil {
		return Invalidated
	}
	if !s.observe(now) {
		return ClockLoss
	}
	if s.pending.IsZero() {
		s.pending = now
		return Queued
	}
	if now.Sub(s.pending) < q.ttl {
		return Coalesced
	}
	s.pending = now
	return ReplacedExpired
}

// Take consumes at most one fixed generic indication. The caller must perform
// any authority check independently; there is no scope or payload in the result.
// Take 最多消费一个固定通用提示。调用方必须独立校验权限；结果不含作用域或载荷。
func (q *Queue) Take(l *Lease, now time.Time) Result {
	q.mu.Lock()
	defer q.mu.Unlock()
	s := q.current(l)
	if s == nil {
		return Invalidated
	}
	if !s.observe(now) {
		return ClockLoss
	}
	if s.pending.IsZero() {
		return Empty
	}
	old := s.pending
	s.pending = time.Time{}
	if now.Sub(old) >= q.ttl {
		return Expired
	}
	return Ready
}

func (q *Queue) current(l *Lease) *slot {
	if l == nil {
		return nil
	}
	s := q.lifecycle[l.scope]
	if s == nil || s.lease != l {
		return nil
	}
	return s
}

func (s *slot) observe(now time.Time) bool {
	if now.IsZero() || now.Before(s.last) {
		s.pending = time.Time{}
		return false
	}
	s.last = now
	return true
}
