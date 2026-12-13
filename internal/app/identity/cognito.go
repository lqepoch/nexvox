// Package identity composes trusted Cognito verification and local identity binding.
// Package identity 组装可信 Cognito 验证与本地身份关联。
package identity

import (
	"context"
	"errors"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
)

var (
	// ErrInvalidConfig reports invalid application authentication configuration.
	// ErrInvalidConfig 表示应用认证配置无效。
	ErrInvalidConfig = errors.New("invalid application authentication configuration")
	// ErrUnavailable reports missing current trusted keys or binding authority.
	// ErrUnavailable 表示缺少当前可信密钥或身份关联权威。
	ErrUnavailable = errors.New("application authentication unavailable")
	// ErrUnauthenticated reports an invalid credential or a denied identity mapping.
	// ErrUnauthenticated 表示凭证无效或身份映射未获准。
	ErrUnauthenticated = errors.New("application identity not authenticated")
	// ErrNoBinding is returned by an authority for an explicitly absent or revoked mapping.
	// ErrNoBinding 由权威来源在映射确认不存在或已撤销时返回。
	ErrNoBinding = errors.New("no active local identity binding")
)

const (
	minRefreshInterval = 10 * time.Millisecond
	maxRefreshWait     = 5 * time.Second
	maxBindingWait     = 5 * time.Second
	maxBindingAge      = 5 * time.Minute
	maxSubjectSize     = 256
)

// UserID identifies a local user, not a bare provider subject.
// UserID 标识本地用户，不是未绑定的身份提供方主体。
type UserID struct{ id message.ID }

// ParseUserID validates local identifier syntax; it does not grant authority.
// ParseUserID 校验本地标识符语法，不授予任何权限。
func ParseUserID(raw string) (UserID, error) {
	id, err := message.ParseID(raw)
	return UserID{id: id}, err
}

// String returns the canonical local identifier.
// String 返回规范的本地标识符。
func (u UserID) String() string { return u.id.String() }

// IssuerSubject identifies an external subject in one explicitly trusted issuer namespace.
// IssuerSubject 标识某一明确可信签发方命名空间内的外部主体。
type IssuerSubject struct {
	Issuer  string
	Subject string
}

// Binding is an authoritative lookup result and its exclusive validity limits.
// Binding 是权威查询结果及其排他性的有效期上限。
// ObservedAt is when the authority confirmed the mapping, not the current request time for cached data.
// ObservedAt 是权威来源确认关联的时间，不是缓存数据被读取时的当前请求时间。
type Binding struct {
	External         IssuerSubject
	Tenant           channel.TenantID
	User             UserID
	ObservedAt       time.Time
	ValidUntil       time.Time
	DirectoryVersion DirectoryVersion
}

// Resolver loads a current issuer/subject binding. It must honor context cancellation.
// Resolver 加载当前签发方与主体的关联；必须响应上下文取消。
// Return ErrNoBinding for explicit absence/revocation, and an error when facts cannot be verified.
// 已确认不存在或撤销时返回 ErrNoBinding；无法核验事实时返回错误。
type Resolver interface {
	ResolveBinding(context.Context, IssuerSubject) (Binding, error)
}

// Authenticated is the local, time-bounded result delivered to trusted callers.
// Authenticated 是交付可信调用方的本地限时认证结果。
type Authenticated struct {
	Tenant    channel.TenantID
	User      UserID
	ExpiresAt time.Time
}

// Config supplies explicit Cognito policy, resolver and operation budgets.
// Config 提供明确的 Cognito 策略、解析器及操作时限。
type Config struct {
	Cognito cognito.Config
	// Tenant pins this issuer configuration to one independently approved local tenant.
	// Tenant 将此签发方配置固定到独立批准的本地租户。
	Tenant          channel.TenantID
	Resolver        Resolver
	RefreshInterval time.Duration
	RefreshTimeout  time.Duration
	BindingTimeout  time.Duration
	MaxBindingAge   time.Duration
}

type verifierPort interface {
	Verify(context.Context, string, time.Time) (cognito.Identity, error)
}

type refreshPort interface {
	Refresh(context.Context) error
}

type refreshFactory func(context.Context) (refreshPort, error)

type tickSource func(time.Duration) (<-chan time.Time, func())

// Authenticator owns startup and periodic refresh for one explicitly trusted issuer.
// Authenticator 管理一个明确可信签发方的启动加载及定时刷新。
type Authenticator struct {
	cfg    Config
	verify verifierPort
	now    func() time.Time
	owner  context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

// StartCognito binds production verifier and JWKS loader; it returns only after a first refresh.
// StartCognito 绑定正式验证器与 JWKS 加载器，且仅在首次刷新成功后返回。
// The parent context owns the service lifetime, not any one authentication request.
// 父上下文管理服务生命周期，不能使用单个认证请求的上下文。
func StartCognito(parent context.Context, cfg Config) (*Authenticator, error) {
	if parent == nil || !configValid(cfg) {
		return nil, ErrInvalidConfig
	}
	verifier, err := cognito.New(cfg.Cognito)
	if err != nil {
		return nil, ErrInvalidConfig
	}
	return start(parent, cfg, verifier, func(owner context.Context) (refreshPort, error) {
		return cognito.NewJWKSLoader(owner, verifier)
	}, time.Now, realCognitoTicks)
}

func configValid(cfg Config) bool {
	age := cfg.Cognito.MaxKeyAge
	return cfg.Resolver != nil && cfg.Tenant.String() != "" && cfg.Cognito.Issuer != "" && age > 0 &&
		cfg.RefreshInterval >= minRefreshInterval && cfg.RefreshInterval <= age/2 &&
		cfg.RefreshTimeout > 0 && cfg.RefreshTimeout <= maxRefreshWait &&
		cfg.RefreshTimeout < age-cfg.RefreshInterval &&
		cfg.BindingTimeout > 0 && cfg.BindingTimeout <= maxBindingWait &&
		cfg.MaxBindingAge > 0 && cfg.MaxBindingAge <= maxBindingAge
}

func start(parent context.Context, cfg Config, verifier verifierPort, newLoader refreshFactory, now func() time.Time, ticks tickSource) (*Authenticator, error) {
	owner, cancel := context.WithCancel(parent)
	loader, err := newLoader(owner)
	if err != nil {
		cancel()
		return nil, ErrInvalidConfig
	}
	a := &Authenticator{cfg: cfg, verify: verifier, now: now, owner: owner, cancel: cancel, done: make(chan struct{})}
	if err := a.refresh(loader); err != nil {
		cancel()
		return nil, err
	}
	if err := owner.Err(); err != nil {
		cancel()
		return nil, errors.Join(ErrUnavailable, err)
	}
	tick, stop := ticks(cfg.RefreshInterval)
	go func() {
		defer close(a.done)
		defer stop()
		for {
			select {
			case <-owner.Done():
				return
			case <-tick:
				if owner.Err() != nil {
					return
				}
				// Failed refreshes never bypass verifier key expiry on authentication.
				// 刷新失败不会绕过认证时的验证器密钥过期检查。
				_ = a.refresh(loader)
			}
		}
	}()
	return a, nil
}

func (a *Authenticator) refresh(loader refreshPort) error {
	ctx, cancel := context.WithTimeout(a.owner, a.cfg.RefreshTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return errors.Join(ErrUnavailable, err)
	}
	err := loader.Refresh(ctx)
	if cause := ctx.Err(); cause != nil {
		return errors.Join(ErrUnavailable, cause)
	}
	if err != nil {
		return ErrUnavailable
	}
	return nil
}

// Authenticate verifies the credential, resolves the authoritative local binding, and rechecks trust before return.
// Authenticate 验证凭证、解析权威本地关联，并在返回前重新检查可信状态。
func (a *Authenticator) Authenticate(ctx context.Context, raw string) (Authenticated, error) {
	return a.authenticate(ctx, raw, nil)
}

func (a *Authenticator) authenticate(ctx context.Context, raw string, directory *VerifiedDirectoryBinding) (Authenticated, error) {
	if a == nil || a.owner == nil || ctx == nil || a.owner.Err() != nil {
		return Authenticated{}, ErrUnavailable
	}
	if raw == "" {
		return Authenticated{}, ErrUnauthenticated
	}
	op, cancel := context.WithTimeout(ctx, a.cfg.BindingTimeout)
	defer cancel()
	stop := context.AfterFunc(a.owner, cancel)
	defer stop()
	if err := a.owner.Err(); err != nil {
		return Authenticated{}, ErrUnavailable
	}
	firstNow := a.now()
	external, err := a.check(op, raw, firstNow)
	if err != nil {
		return Authenticated{}, err
	}
	key := IssuerSubject{Issuer: external.Issuer, Subject: external.Subject}
	binding, err := a.cfg.Resolver.ResolveBinding(op, key)
	if cause := op.Err(); cause != nil {
		return Authenticated{}, errors.Join(ErrUnavailable, cause)
	}
	if a.owner.Err() != nil {
		return Authenticated{}, ErrUnavailable
	}
	if errors.Is(err, ErrNoBinding) {
		return Authenticated{}, ErrUnauthenticated
	}
	if err != nil {
		return Authenticated{}, ErrUnavailable
	}
	now := a.now()
	if now.IsZero() || now.Before(firstNow) || binding.ObservedAt.IsZero() || now.Before(binding.ObservedAt) {
		return Authenticated{}, ErrUnavailable
	}
	validity := minTime(binding.ValidUntil, binding.ObservedAt.Add(a.cfg.MaxBindingAge), external.ExpiresAt)
	if binding.External != key || a.cfg.Tenant.String() == "" || binding.Tenant != a.cfg.Tenant || binding.User.String() == "" ||
		binding.ValidUntil.IsZero() || !now.Before(validity) {
		return Authenticated{}, ErrUnavailable
	}
	// A slow resolver must not return a grant verified against old or now-expired keys.
	// 即使解析器调用较慢，也不能返回基于旧密钥或已过期密钥确认的授权。
	confirmed, err := a.check(op, raw, now)
	if err != nil {
		return Authenticated{}, err
	}
	if confirmed.Issuer != external.Issuer || confirmed.Subject != external.Subject || !confirmed.ExpiresAt.Equal(external.ExpiresAt) {
		return Authenticated{}, ErrUnauthenticated
	}
	finished := a.now()
	if a.owner.Err() != nil || op.Err() != nil || finished.Before(now) || !finished.Before(validity) {
		return Authenticated{}, ErrUnavailable
	}
	if directory != nil {
		if !binding.DirectoryVersion.valid() {
			return Authenticated{}, ErrUnauthenticated
		}
		*directory = VerifiedDirectoryBinding{tenant: binding.Tenant, user: binding.User, version: binding.DirectoryVersion}
	}
	return Authenticated{Tenant: binding.Tenant, User: binding.User, ExpiresAt: validity.UTC()}, nil
}

func (a *Authenticator) check(ctx context.Context, raw string, now time.Time) (cognito.Identity, error) {
	if err := ctx.Err(); err != nil {
		return cognito.Identity{}, errors.Join(ErrUnavailable, err)
	}
	if now.IsZero() {
		return cognito.Identity{}, ErrUnavailable
	}
	external, err := a.verify.Verify(ctx, raw, now)
	switch {
	case errors.Is(err, cognito.ErrInvalidToken):
		return cognito.Identity{}, ErrUnauthenticated
	case err != nil || ctx.Err() != nil:
		return cognito.Identity{}, ErrUnavailable
	case external.Issuer != a.cfg.Cognito.Issuer || external.Subject == "" || len(external.Subject) > maxSubjectSize || !now.Before(external.ExpiresAt):
		return cognito.Identity{}, ErrUnauthenticated
	default:
		return external, nil
	}
}

func minTime(first time.Time, rest ...time.Time) time.Time {
	for _, next := range rest {
		if next.Before(first) {
			first = next
		}
	}
	return first
}

// Close stops admission, cancels refresh waits, and waits for the refresh owner to stop.
// Close 停止准入、取消刷新等待，并等待刷新管理协程退出。
func (a *Authenticator) Close(ctx context.Context) error {
	if a == nil || a.cancel == nil || ctx == nil {
		return ErrInvalidConfig
	}
	a.cancel()
	select {
	case <-a.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
