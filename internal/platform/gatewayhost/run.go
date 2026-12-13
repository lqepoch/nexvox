// Package gatewayhost composes the approved managed receiver gateway without altering the emulator path.
// gatewayhost 组装获准的托管接收网关，不改变模拟器路径。
package gatewayhost

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/awsconfig"
	"github.com/lqepoch/nexvox/internal/platform/preflight"
	"github.com/lqepoch/nexvox/internal/platform/protectedruntime"
)

// ErrStartup omits private paths, provider errors and credential material.
// ErrStartup 不包含私有路径、提供方错误或凭证材料。
var ErrStartup = errors.New("approved receiver gateway unavailable")

// Run owns the startup, serving and shutdown of one independently reviewed receiver gateway.
// Run 管理一个独立审阅的接收网关的启动、服务和关闭。
func Run(ctx context.Context, candidate, approval, signature, certPath, keyPath, edgeCAPath string) (result error) {
	if ctx == nil || ctx.Err() != nil {
		return ErrStartup
	}
	plan, err := preflight.LoadGatewayStartup(ctx, candidate, approval, signature)
	if err != nil {
		return ErrStartup
	}
	storage, cache, ingress, route, ok := plan.Value(time.Now())
	if !ok {
		return ErrStartup
	}
	cert, edgeCA, err := preflight.ReadGatewayTLSFiles(ctx, ingress, certPath, keyPath, edgeCAPath)
	if err != nil {
		return ErrStartup
	}
	if _, _, _, _, current := plan.Value(time.Now()); !current {
		return ErrStartup
	}
	owner, stop := context.WithCancel(ctx)
	defer stop()
	if err := awsconfig.VerifyGatewayWorkload(owner, storage); err != nil {
		return ErrStartup
	}
	if _, _, _, _, current := plan.Value(time.Now()); !current {
		return ErrStartup
	}
	tables, binding, err := awsconfig.NewDynamoGateway(owner, storage)
	if err != nil {
		return ErrStartup
	}
	broker, err := NewManagedGatewayBroker(owner, storage, cache)
	if err != nil {
		return ErrStartup
	}
	registry, err := tables.Authority.NewReadOnlyLocalRegistry(route.Tenant(), sessionregistry.Config{
		GlobalLimit: 256, PerUserLimit: 8, ConcurrentNotify: 4, Timeout: ingress.Timeouts.Authority,
		RetryDelay: time.Second, FreshnessLease: 3 * time.Second, Now: time.Now,
	})
	if err != nil {
		return ErrStartup
	}
	if _, _, _, _, current := plan.Value(time.Now()); !current {
		return ErrStartup
	}
	auth, err := identity.StartCognito(owner, identity.Config{
		Cognito: binding.Cognito, Tenant: binding.Tenant, Resolver: tables.Directory,
		RefreshInterval: 30 * time.Second, RefreshTimeout: 2 * time.Second,
		BindingTimeout: ingress.Timeouts.Authority, MaxBindingAge: time.Minute,
	})
	if err != nil {
		return ErrStartup
	}
	defer func() {
		stop()
		wait, cancel := context.WithTimeout(context.WithoutCancel(ctx), ingress.Timeouts.Drain)
		defer cancel()
		if err := auth.Close(wait); err != nil {
			result = ErrStartup
		}
	}()
	if _, _, _, _, current := plan.Value(time.Now()); !current {
		return ErrStartup
	}
	listener, err := (&net.ListenConfig{}).Listen(owner, "tcp", ingress.Listen.String())
	if err != nil {
		return ErrStartup
	}
	issuer, _ := message.ParseID("nexvox-receiver-gateway-v1")
	audience, _ := message.ParseID("nexvox-managed-world")
	host, err := protectedruntime.StartManaged(owner, listener, protectedruntime.Config{
		Accounts: auth, Sessions: tables.Authority, Authorize: tables.Subscriptions.Authorize, Certificate: cert,
		LocalRegistry: registry, IdleRecheck: &protectedruntime.IdleRecheckConfig{Interval: 200 * time.Millisecond, Budget: 500 * time.Millisecond, Batch: 32, Parallel: sessionregistry.MaxConcurrentRechecks},
		Session: identity.SessionConfig{Tenant: route.Tenant(), Issuer: issuer, Audience: audience, Lifetime: time.Minute, Timeout: ingress.Timeouts.Authority},
		WorldAudience: &protectedruntime.WorldAudienceConfig{
			Route: route, Read: tables.Subscriptions.Observe,
			Timing: worldruntime.AudienceConfig{Refresh: 200 * time.Millisecond, Timeout: 500 * time.Millisecond, Lease: 2 * time.Second},
		},
	}, plan, edgeCA, broker)
	if err != nil {
		return ErrStartup
	}
	if err := host.Wait(); err != nil {
		return ErrStartup
	}
	return nil
}
