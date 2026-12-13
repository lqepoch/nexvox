// Package privatemessage defines the private message acceptance boundary.
// Package privatemessage 定义私信接收边界。
package privatemessage

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

var (
	// ErrInvalid denotes malformed or out-of-scope input.
	// ErrInvalid 表示输入错误或超出作用域。
	ErrInvalid = errors.New("invalid private send")
	// ErrDenied conceals missing, blocked, or stale authorization.
	// ErrDenied 隐藏缺失、被屏蔽或过期的授权。
	ErrDenied = errors.New("private send not available")
	// ErrConflict denotes the same retry key with different content.
	// ErrConflict 表示同一重试键对应不同内容。
	ErrConflict = errors.New("private retry content conflict")
	// ErrUnconfirmed means an exact retry may be needed to resolve the outcome.
	// ErrUnconfirmed 表示可能需要原样重试以确认接收结果。
	ErrUnconfirmed = errors.New("private acceptance unconfirmed")
)

const (
	// MaxBodyBytes caps plain-text content before checking policy or hashing.
	// MaxBodyBytes 在核验策略或计算哈希前限制纯文本大小。
	MaxBodyBytes = 4096
	// MaxRecent limits one coherent private history response.
	// MaxRecent 限制一次一致性私信历史响应的最大条数。
	MaxRecent   = 8
	maxTimeout  = 3 * time.Second
	maxGrantAge = time.Minute
)

// Scope binds an authenticated actor to an authoritative counterpart and canonical pair.
// Scope 将认证主体绑定到权威对方及规范参与者对。
type Scope struct {
	Actor, Peer channel.PrivateParticipant
	Pair        channel.PrivatePair
}

// Request carries a retry key and exact UTF-8 message content, not a client-supplied grant.
// Request 携带重试键及确切 UTF-8 消息内容，不携带客户端授权。
type Request struct {
	Scope    Scope
	RetryKey message.ID
	Body     string
}

// Grant is an exact private-send decision, not a general read or subscription grant.
// Grant 针对确切私信发送作出决定，不是通用读取或订阅授权。
// Fence must identify authoritative state that the append backend can check atomically.
// Fence 必须标识写入后端能够原子校验的权威状态。
type Grant struct {
	Scope                  Scope
	Allowed                bool
	ObservedAt, ValidUntil time.Time
	Fence                  message.ID
}

// Policy must check current identity, relationship, and moderation for private send.
// Policy 必须核验私信发送所需的当前身份、关系及审核状态。
// Ports must honor context deadlines and must not return cached allows as fresh.
// 各端口必须遵守上下文期限，不得将缓存允许伪装为实时核验。
type Policy interface {
	CheckSend(context.Context, Scope) (Grant, error)
}

// Record uses private-domain digests for namespace and exact request identity.
// Record 使用私信域专用摘要隔离命名空间并标识确切请求。
type Record struct {
	Request          Request
	Key, ContentHash [32]byte
	Grant            Grant
}

// Receipt identifies a committed acceptance, not delivery to a subscriber.
// Receipt 标识已提交的接收，不代表订阅者已收到消息。
type Receipt struct {
	Key, ContentHash [32]byte
	ID               message.ID
}

// Appender must check the fence (including expiration) atomically with acceptance/replay.
// Appender 必须在接收或返回重试结果时原子检查栅栏（包括到期时间）。
// Commit the message and dispatch intent together, or return ErrDenied if fencing is unavailable.
// 消息与分发意图须共同提交；若无法校验栅栏则返回 ErrDenied。
// A retry with the same Key and ContentHash returns the original receipt; changed content conflicts.
// Key 和 ContentHash 相同的重试返回原凭证；内容变化则冲突。
type Appender interface {
	AppendPrivate(context.Context, Record) (Receipt, error)
}

// Service requires trusted ports; it does not authenticate wire input or provide a route.
// Service 需要可信端口，不认证传输输入，也不提供路由。
type Service struct {
	policy  Policy
	store   Appender
	now     func() time.Time
	timeout time.Duration
}

// New requires explicit finite operation time and a trusted clock.
// New 要求明确的有限操作时长及可信时钟。
func New(policy Policy, store Appender, now func() time.Time, timeout time.Duration) (*Service, error) {
	if policy == nil || store == nil || now == nil || timeout <= 0 || timeout > maxTimeout {
		return nil, ErrInvalid
	}
	return &Service{policy, store, now, timeout}, nil
}

// Send rechecks exact policy on every attempt, including exact retries.
// Send 每次尝试均重新检查确切策略，包括原样重试。
func (s *Service) Send(ctx context.Context, req Request) (Receipt, error) {
	if s == nil || s.now == nil || ctx == nil || !valid(req) {
		return Receipt{}, ErrInvalid
	}
	op, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	if !operationCurrent(op) {
		return Receipt{}, ErrDenied
	}
	key := digest("nexvox/private-send/key/v1", req.Scope.Actor.Tenant().String(), req.Scope.Actor.Account(), req.Scope.Peer.Account(), req.RetryKey.String())
	hash := digest("nexvox/private-send/content/v1", string(key[:]), req.Body)
	started := s.now()
	if started.IsZero() {
		return Receipt{}, ErrDenied
	}
	grant, err := s.policy.CheckSend(op, req.Scope)
	now := s.now()
	if err != nil || !operationCurrent(op) || !grant.Allowed || grant.Scope != req.Scope || grant.Fence.String() == "" ||
		now.Before(started) || grant.ObservedAt.IsZero() || grant.ObservedAt.Before(started) || now.Before(grant.ObservedAt) ||
		now.Sub(grant.ObservedAt) > maxGrantAge || !now.Before(grant.ValidUntil) {
		return Receipt{}, ErrDenied
	}
	receipt, err := s.store.AppendPrivate(op, Record{req, key, hash, grant})
	// Withholding a late result does not establish that the write rolled back.
	// 不返回迟到的结果，并不能证明写入已回滚。
	if !operationCurrent(op) {
		return Receipt{}, ErrUnconfirmed
	}
	finished := s.now()
	if finished.IsZero() || finished.Before(now) || !finished.Before(grant.ValidUntil) || !operationCurrent(op) {
		return Receipt{}, ErrUnconfirmed
	}
	switch {
	case errors.Is(err, ErrDenied):
		return Receipt{}, ErrDenied
	case errors.Is(err, ErrConflict):
		return Receipt{}, ErrConflict
	case err != nil || receipt.ID.String() == "" || receipt.Key != key || receipt.ContentHash != hash:
		return Receipt{}, ErrUnconfirmed
	}
	return receipt, nil
}

func operationCurrent(ctx context.Context) bool {
	// Context deadlines use the process clock, not the injected authority clock.
	// 上下文截止时间使用进程时钟，而非注入的权威时钟。
	deadline, bounded := ctx.Deadline()
	return bounded && ctx.Err() == nil && time.Now().Before(deadline)
}

func valid(req Request) bool {
	peer, ok := req.Scope.Pair.Other(req.Scope.Actor)
	return ok && req.Scope.Peer == peer && req.RetryKey.String() != "" && len(req.Body) > 0 &&
		len(req.Body) <= MaxBodyBytes && utf8.ValidString(req.Body) && strings.TrimSpace(req.Body) != ""
}

func digest(namespace string, fields ...string) [32]byte {
	h := sha256.New()
	var size [4]byte
	for _, field := range append([]string{namespace}, fields...) {
		binary.BigEndian.PutUint32(size[:], uint32(len(field)))
		h.Write(size[:])
		h.Write([]byte(field))
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}
