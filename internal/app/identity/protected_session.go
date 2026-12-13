package identity

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"sync/atomic"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/domain/session"
)

// CognitoAccount authenticates a provider access token to an already bound local account.
// CognitoAccount 将提供方访问令牌认证为已绑定的本地账户。
type CognitoAccount interface {
	Authenticate(context.Context, string) (Authenticated, error)
}

// ProtectedActor is the exact authority-owned identity pinned to a session.
// ProtectedActor 是固定于会话中的确切权威身份。
type ProtectedActor struct {
	Tenant     channel.TenantID
	Account    UserID
	Character  message.ID
	World      channel.WorldID
	Generation session.Generation
	Revision   uint64
}

// SessionBinding is the current independently provisioned authority record.
// SessionBinding 是当前独立配置的权威记录。
type SessionBinding struct {
	Actor      ProtectedActor
	Active     bool
	ValidUntil time.Time
}

// IssuedSession is immutable; the store sees only a digest, never its bearer.
// IssuedSession 不可变；存储层只接收摘要，绝不接收凭据。
type IssuedSession struct {
	Actor     ProtectedActor
	Issuer    message.ID
	Audience  message.ID
	ExpiresAt time.Time
}

// SessionDigest keys an issued session without storing the original bearer.
// SessionDigest 用摘要定位已签发会话，不保存原始凭据。
type SessionDigest [sha256.Size]byte

// ProtectedSessionStore must issue conditionally and reread each decision coherently.
// ProtectedSessionStore 必须以条件事务签发，并以一致快照读取每次决策。
type ProtectedSessionStore interface {
	CurrentBinding(context.Context, channel.TenantID, UserID) (SessionBinding, error)
	Issue(context.Context, SessionDigest, IssuedSession, SessionBinding) error
	Read(context.Context, SessionDigest) (IssuedSession, SessionBinding, error)
}

// SealedSessionLookup is issued internally only during revalidation. Its
// exact keys address current authority, not cached authorization.
// SealedSessionLookup 仅由内部重校验流程签发。其确切键指向当前权威，并非缓存授权。
type SealedSessionLookup struct {
	digest  SessionDigest
	tenant  channel.TenantID
	account UserID
}

// Keys returns the exact storage keys derived from the original sealed row.
// Keys 返回从原始封存行得到的确切存储键。
func (s SealedSessionLookup) Keys() (SessionDigest, channel.TenantID, UserID) {
	return s.digest, s.tenant, s.account
}

func (SealedSessionLookup) String() string     { return "[redacted sealed session lookup]" }
func (s SealedSessionLookup) GoString() string { return s.String() }

// SealedSessionStore optionally rereads the exact issued/current pair in one
// coherent operation. An attempted optimized read never falls back.
// SealedSessionStore 可选使用一次一致操作读取确切签发行和当前关联；
// 一旦尝试此路径，失败时不会回退。
type SealedSessionStore interface {
	ReadSealed(context.Context, SealedSessionLookup) (IssuedSession, SessionBinding, error)
}

// SessionConfig supplies trusted token class and explicit operation and lifetime bounds.
// SessionConfig 提供可信令牌类别及显式的操作与有效期上限。
type SessionConfig struct {
	Tenant   channel.TenantID
	Issuer   message.ID
	Audience message.ID
	Lifetime time.Duration
	Timeout  time.Duration
}

// ProtectedSessions provides an account-to-session exchange and shared ingress verifier.
// ProtectedSessions 提供账户到会话的交换及共享入口验证器。
type ProtectedSessions struct {
	private *privateSessionIssuer

	accounts CognitoAccount
	store    ProtectedSessionStore
	config   SessionConfig
	now      func() time.Time
	last     atomic.Int64
}

const (
	sessionEntropy = 32
	sessionEncoded = 43
	maxSessionLife = 15 * time.Minute
	maxSessionWork = 3 * time.Second
)

// NewProtectedSessions requires explicit trust inputs; it selects no default provider.
// NewProtectedSessions 要求显式可信输入，不自行选择默认提供方。
func NewProtectedSessions(accounts CognitoAccount, store ProtectedSessionStore, cfg SessionConfig) (*ProtectedSessions, error) {
	if accounts == nil || store == nil || cfg.Tenant.String() == "" || cfg.Issuer.String() == "" || cfg.Audience.String() == "" ||
		cfg.Lifetime <= 0 || cfg.Lifetime > maxSessionLife || cfg.Timeout <= 0 || cfg.Timeout > maxSessionWork {
		return nil, ErrInvalidConfig
	}
	return &ProtectedSessions{accounts: accounts, store: store, config: cfg, now: time.Now}, nil
}

// SessionBearer is secret; expose it only in the intended successful exchange response.
// SessionBearer 是秘密，仅在预期的成功交换响应中显式输出。
type SessionBearer struct{ secret string }

// Reveal returns the bearer for the authorized caller, never for diagnostics.
// Reveal 返回用于授权调用方的凭据，绝不用于诊断。
func (b SessionBearer) Reveal() string { return b.secret }

// String renders a fixed redaction.
// String 渲染固定脱敏值。
func (b SessionBearer) String() string { return "[redacted session bearer]" }

// GoString also prevents Go-syntax formatting from exposing the bearer.
// GoString 同样阻止 Go 语法格式化暴露凭据。
func (b SessionBearer) GoString() string { return b.String() }

// Exchange authorizes the requested character only against the independently owned binding.
// Exchange 仅根据独立拥有的关联授权所请求角色。
// It never returns a bearer on ambiguous or late commit.
// 提交结果不确定或超时时，绝不返回凭据。
func (s *ProtectedSessions) Exchange(ctx context.Context, credential string, character message.ID) (SessionBearer, time.Time, error) {
	if ctx == nil || credential == "" || character.String() == "" {
		return SessionBearer{}, time.Time{}, ErrUnauthenticated
	}
	ctx, cancel := context.WithTimeout(ctx, s.config.Timeout)
	defer cancel()
	if _, current := s.sample(ctx); !current {
		return SessionBearer{}, time.Time{}, ErrUnavailable
	}
	var account Authenticated
	var directory VerifiedDirectoryBinding
	var err error
	if s.private != nil {
		account, err = s.private.accounts.authenticate(ctx, credential, &directory)
	} else {
		account, err = s.accounts.Authenticate(ctx, credential)
	}
	now, current := s.sample(ctx)
	if err != nil || !current {
		if !current || !errors.Is(err, ErrUnauthenticated) {
			return SessionBearer{}, time.Time{}, ErrUnavailable
		}
		return SessionBearer{}, time.Time{}, ErrUnauthenticated
	}
	if !account.ExpiresAt.After(now) || account.Tenant != s.config.Tenant || account.User.String() == "" {
		return SessionBearer{}, time.Time{}, ErrUnauthenticated
	}
	binding, err := s.store.CurrentBinding(ctx, account.Tenant, account.User)
	now, current = s.sample(ctx)
	if err != nil || !current {
		return SessionBearer{}, time.Time{}, protectedReadError(current, err)
	}
	if !validSessionBinding(binding, now) || binding.Actor.Tenant != account.Tenant || binding.Actor.Account != account.User ||
		binding.Actor.Character != character {
		return SessionBearer{}, time.Time{}, ErrUnauthenticated
	}
	expires := minTime(now.Add(s.config.Lifetime), account.ExpiresAt, binding.ValidUntil).UTC()
	if !expires.After(now) {
		return SessionBearer{}, time.Time{}, ErrUnauthenticated
	}
	var entropy [sessionEntropy]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return SessionBearer{}, time.Time{}, ErrUnavailable
	}
	row := IssuedSession{Actor: binding.Actor, Issuer: s.config.Issuer, Audience: s.config.Audience, ExpiresAt: expires}
	digest := sha256.Sum256(entropy[:])
	if s.private != nil {
		err = s.private.store.IssuePrivateAnchor(ctx, digest, row, binding, directory)
	} else {
		err = s.store.Issue(ctx, digest, row, binding)
	}
	now, current = s.sample(ctx)
	if err != nil || !current {
		return SessionBearer{}, time.Time{}, protectedReadError(current, err)
	}
	if !now.Before(expires) {
		return SessionBearer{}, time.Time{}, ErrUnauthenticated
	}
	return SessionBearer{secret: base64.RawURLEncoding.EncodeToString(entropy[:])}, expires, nil
}

// ActiveSession reports the actor and exact current exclusive ingress deadline.
// ActiveSession 表示主体以及当前严格排他的入口有效期。
type ActiveSession struct {
	Actor     ProtectedActor
	ExpiresAt time.Time
}

// SessionReference is a sealed, process-local session handle for subsequent fresh checks.
// SessionReference 是供后续实时校验使用的密封进程内会话句柄。
// It retains a digest, not the bearer; never serialize or use it as a wire credential.
// 它保留摘要而非凭据；切勿序列化或当成传输凭据。
type SessionReference struct {
	owner    *ProtectedSessions
	digest   SessionDigest
	issued   IssuedSession
	deadline time.Time
}

// String prevents ordinary diagnostics from exposing the sealed reference.
// String 防止普通诊断输出密封引用。
func (r SessionReference) String() string { return "[redacted session reference]" }

// GoString prevents Go-syntax formatting from exposing the sealed reference.
// GoString 防止 Go 语法格式化输出密封引用。
func (r SessionReference) GoString() string { return r.String() }

// Validate checks the exact issued token and current actor binding at ingress.
// Validate 在入口校验确切已签发令牌及当前主体关联。
// This is a point-in-time admission, not a later dispatch or write receipt.
// 这是一个时间点上的准入，不是随后分发或写入的收据。
func (s *ProtectedSessions) Validate(ctx context.Context, token string) (ActiveSession, error) {
	ref, err := s.Bind(ctx, token)
	if err != nil {
		return ActiveSession{}, err
	}
	active, _ := ref.Initial()
	return active, nil
}

// OwnsReference reports exact issuer-instance provenance; it is not a freshness decision.
// OwnsReference 判断引用是否来自同一个签发实例，不代表凭据仍然有效。
func (s *ProtectedSessions) OwnsReference(ref SessionReference) bool {
	return s != nil && ref.owner == s
}

// Bind validates the bearer once and seals the exact issued row and ingress deadline.
// Bind 校验一次凭据，并封存确切签发行及入口时限。
func (s *ProtectedSessions) Bind(ctx context.Context, token string) (SessionReference, error) {
	if ctx == nil || len(token) != sessionEncoded {
		return SessionReference{}, ErrUnauthenticated
	}
	var entropy [sessionEntropy]byte
	n, err := base64.RawURLEncoding.Strict().Decode(entropy[:], []byte(token))
	if err != nil || n != len(entropy) || base64.RawURLEncoding.EncodeToString(entropy[:]) != token {
		return SessionReference{}, ErrUnauthenticated
	}
	digest := sha256.Sum256(entropy[:])
	active, row, err := s.validateDigest(ctx, digest, nil)
	if err != nil {
		return SessionReference{}, err
	}
	return SessionReference{owner: s, digest: digest, issued: row, deadline: active.ExpiresAt}, nil
}

// SameIssuedSession compares sealed, process-local references without revealing either credential.
// Admission must still independently revalidate the current connection and its original deadline.
// SameIssuedSession 比较进程内密封会话引用，不暴露任何凭据。
// 准入仍须独立复核当前连接及其原始时限。
func (r SessionReference) SameIssuedSession(other SessionReference) bool {
	return r.owner != nil && r.owner == other.owner && r.digest == other.digest && sameIssuedRow(r.issued, other.issued)
}

func sameIssuedRow(a, b IssuedSession) bool {
	return a.Actor == b.Actor && a.Issuer == b.Issuer && a.Audience == b.Audience && a.ExpiresAt.Equal(b.ExpiresAt)
}

// Initial yields the original verified snapshot only from a sealed reference.
// Initial 仅从密封引用返回最初已验证的快照。
func (r SessionReference) Initial() (ActiveSession, bool) {
	if r.owner == nil {
		return ActiveSession{}, false
	}
	return ActiveSession{Actor: r.issued.Actor, ExpiresAt: r.deadline}, true
}

// Revalidate rereads the exact sealed session and current binding without the bearer.
// Revalidate 不使用原凭据，重新读取消费者绑定的确切会话及当前关联。
// A fresh authority lease cannot extend an older connection's original deadline.
// 刷新的权威有效期不会延长旧连接的原始时限。
func (r SessionReference) Revalidate(ctx context.Context) (ActiveSession, error) {
	if ctx == nil || r.owner == nil {
		return ActiveSession{}, ErrUnauthenticated
	}
	active, _, err := r.owner.validateDigest(ctx, r.digest, &r)
	return active, err
}

func (s *ProtectedSessions) validateDigest(ctx context.Context, digest SessionDigest, ref *SessionReference) (ActiveSession, IssuedSession, error) {
	ctx, cancel := context.WithTimeout(ctx, s.config.Timeout)
	defer cancel()
	if _, current := s.sample(ctx); !current {
		return ActiveSession{}, IssuedSession{}, ErrUnavailable
	}
	row, binding, err := s.readForValidation(ctx, digest, ref)
	now, current := s.sample(ctx)
	if err != nil || !current {
		return ActiveSession{}, IssuedSession{}, protectedReadError(current, err)
	}
	if row.Actor.Tenant != s.config.Tenant || row.Issuer != s.config.Issuer || row.Audience != s.config.Audience || row.Actor != binding.Actor || !validSessionBinding(binding, now) {
		return ActiveSession{}, IssuedSession{}, ErrUnauthenticated
	}
	lifetime, err := session.New(row.ExpiresAt, row.Actor.Generation)
	if err != nil || lifetime.Check(now, binding.Actor.Generation) != nil {
		return ActiveSession{}, IssuedSession{}, ErrUnauthenticated
	}
	expires := minTime(row.ExpiresAt, binding.ValidUntil)
	if ref != nil {
		// The same digest may not rebind to a different, independently valid issued row.
		// 同一摘要不能重新关联到另一条独立有效的签发行。
		if !sameIssuedRow(row, ref.issued) {
			return ActiveSession{}, IssuedSession{}, ErrUnauthenticated
		}
		expires = minTime(expires, ref.deadline)
		if !now.Before(expires) {
			return ActiveSession{}, IssuedSession{}, ErrUnauthenticated
		}
	}
	return ActiveSession{Actor: row.Actor, ExpiresAt: expires}, row, nil
}

func (s *ProtectedSessions) readForValidation(ctx context.Context, digest SessionDigest, ref *SessionReference) (IssuedSession, SessionBinding, error) {
	if ref != nil {
		if store, ok := s.store.(SealedSessionStore); ok {
			actor := ref.issued.Actor
			return store.ReadSealed(ctx, SealedSessionLookup{digest: digest, tenant: actor.Tenant, account: actor.Account})
		}
	}
	return s.store.Read(ctx, digest)
}

func validSessionBinding(binding SessionBinding, now time.Time) bool {
	a := binding.Actor
	return binding.Active && binding.ValidUntil.After(now) && a.Generation > 0 && a.Revision > 0 &&
		a.Tenant.String() != "" && a.Account.String() != "" && a.Character.String() != "" && a.World.String() != ""
}

func protectedReadError(current bool, err error) error {
	if current && errors.Is(err, ErrNoBinding) {
		return ErrUnauthenticated
	}
	return ErrUnavailable
}

func (s *ProtectedSessions) sample(ctx context.Context) (time.Time, bool) {
	now := s.now()
	wall := now.UnixNano()
	if wall <= 0 || !time.Unix(0, wall).Equal(now) {
		return time.Time{}, false
	}
	for last := s.last.Load(); ; last = s.last.Load() {
		if wall < last {
			return time.Time{}, false
		}
		if s.last.CompareAndSwap(last, wall) {
			// Use the real process clock for the operation deadline independently of authority time.
			// 操作时限使用真实进程时钟，与权威时间独立。
			deadline, bounded := ctx.Deadline()
			return now.UTC(), bounded && ctx.Err() == nil && time.Now().Before(deadline)
		}
	}
}
