package identity

import (
	"context"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
)

const workloadEvidenceLifetime = 30 * time.Second

// CognitoWorkloadConfig pins a dedicated machine client to one local service identity and world.
// CognitoWorkloadConfig 将独立机器客户端固定到一个本地服务身份和世界。
type CognitoWorkloadConfig struct {
	Cognito        cognito.Config
	PlayerClientID string
	Service        message.ID
	Scope          channel.ChannelScope
	RefreshEvery   time.Duration
	RefreshTimeout time.Duration
	VerifyTimeout  time.Duration
}

// WorkloadAuthenticator uses the shared Cognito key lifecycle without exposing a player authenticator.
// WorkloadAuthenticator 复用 Cognito 公钥生命周期，但不暴露玩家认证器。
type WorkloadAuthenticator struct {
	auth    *Authenticator
	service message.ID
	scope   channel.ChannelScope
}

// WorkloadEvidence authenticates a caller; it is not a resource grant or a player session.
// WorkloadEvidence 证明调用方身份，不是资源授权或玩家会话。
type WorkloadEvidence struct {
	service message.ID
	scope   channel.ChannelScope
	until   time.Time
}

// EvidenceFor limits authenticated workload evidence to the exact configured scope and time.
// EvidenceFor 将工作负载身份凭据限定在配置的确切范围和时刻。
func (e WorkloadEvidence) EvidenceFor(scope channel.ChannelScope, now time.Time) (message.ID, time.Time, bool) {
	if !scope.Valid() || scope != e.scope || e.service.String() == "" || now.IsZero() || !now.Before(e.until) {
		return message.ID{}, time.Time{}, false
	}
	return e.service, e.until, true
}

func (e WorkloadEvidence) String() string   { return "[redacted workload evidence]" }
func (e WorkloadEvidence) GoString() string { return "[redacted workload evidence]" }

type exactWorkloadBinding struct {
	external IssuerSubject
	tenant   channel.TenantID
	service  UserID
}

func (r exactWorkloadBinding) ResolveBinding(ctx context.Context, who IssuerSubject) (Binding, error) {
	if ctx == nil || ctx.Err() != nil {
		return Binding{}, ErrUnavailable
	}
	if who != r.external {
		return Binding{}, ErrNoBinding
	}
	now := time.Now()
	return Binding{External: who, Tenant: r.tenant, User: r.service, ObservedAt: now, ValidUntil: now.Add(workloadEvidenceLifetime)}, nil
}

func workloadAuthConfig(cfg CognitoWorkloadConfig) (Config, bool) {
	if !cfg.Scope.Valid() || cfg.Service.String() == "" || cfg.PlayerClientID == "" || cfg.Cognito.ClientID == "" ||
		cfg.Cognito.ClientID == cfg.PlayerClientID || len(cfg.Cognito.RequiredScopes) != 1 || cfg.Cognito.RequiredScopes[0] == "" {
		return Config{}, false
	}
	return Config{
		Cognito: cfg.Cognito, Tenant: cfg.Scope.Tenant(), Resolver: exactWorkloadBinding{
			external: IssuerSubject{Issuer: cfg.Cognito.Issuer, Subject: cfg.Cognito.ClientID},
			tenant:   cfg.Scope.Tenant(), service: UserID{id: cfg.Service},
		}, RefreshInterval: cfg.RefreshEvery, RefreshTimeout: cfg.RefreshTimeout,
		BindingTimeout: cfg.VerifyTimeout, MaxBindingAge: workloadEvidenceLifetime,
	}, true
}

// StartCognitoWorkloadLocal uses an owned emulator's key source without trusting caller-supplied identity.
// StartCognitoWorkloadLocal 使用自有模拟器的公钥，不信任调用方提供的身份。
func StartCognitoWorkloadLocal(parent context.Context, cfg CognitoWorkloadConfig, source LocalCognitoKeys) (*WorkloadAuthenticator, error) {
	a, valid := workloadAuthConfig(cfg)
	if !valid {
		return nil, ErrInvalidConfig
	}
	authority, err := StartCognitoLocal(parent, a, source)
	if err != nil {
		return nil, err
	}
	return &WorkloadAuthenticator{auth: authority, service: cfg.Service, scope: cfg.Scope}, nil
}

// Authenticate verifies exact issuer, machine client, subject and scope before yielding identity evidence.
// Authenticate 在签发身份凭据前核验确切签发方、机器客户端、主体和作用域。
func (w *WorkloadAuthenticator) Authenticate(ctx context.Context, token string) (WorkloadEvidence, error) {
	if w == nil || w.auth == nil {
		return WorkloadEvidence{}, ErrUnavailable
	}
	result, err := w.auth.Authenticate(ctx, token)
	if err != nil {
		return WorkloadEvidence{}, err
	}
	if result.Tenant != w.scope.Tenant() || result.User.id != w.service {
		return WorkloadEvidence{}, ErrUnauthenticated
	}
	return WorkloadEvidence{service: w.service, scope: w.scope, until: result.ExpiresAt}, nil
}

// Close releases the shared verifier refresh owner.
// Close 释放共用的令牌验证器公钥刷新任务。
func (w *WorkloadAuthenticator) Close(ctx context.Context) error {
	if w == nil || w.auth == nil {
		return ErrInvalidConfig
	}
	return w.auth.Close(ctx)
}
