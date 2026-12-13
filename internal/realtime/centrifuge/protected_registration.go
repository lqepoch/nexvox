package centrifuge

import (
	"context"
	"errors"

	upstream "github.com/centrifugal/centrifuge"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/domain/session"
)

func registerProtectedClient(client *upstream.Client, cfg ProtectedWorldConfig, ref identity.SessionReference) *sessionregistry.Registration {
	active, ok := ref.Initial()
	if !ok {
		client.Disconnect(upstream.DisconnectInvalidToken)
		return nil
	}
	principal, err := sessionregistry.NewPrincipal(active.Actor.Tenant, active.Actor.Account.String())
	lifetime, lifetimeErr := session.New(active.ExpiresAt, active.Actor.Generation)
	if err != nil || lifetimeErr != nil {
		client.Disconnect(upstream.DisconnectInvalidToken)
		return nil
	}
	owner, complete := cfg.acquire()
	if owner == nil {
		client.Disconnect(upstream.DisconnectShutdown)
		return nil
	}
	defer complete()
	ctx, cancel := context.WithTimeout(client.Context(), policyTimeout)
	defer cancel()
	stop := context.AfterFunc(owner, cancel)
	defer stop()
	if owner.Err() != nil {
		cancel()
	}
	registration, err := cfg.LocalRegistry.Register(ctx, principal, client.ID(), lifetime, func(ctx context.Context) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// This only requests a close; the actual close callback releases capacity.
		// 这里只请求关闭，实际关闭的回调才释放容量。
		client.Disconnect(upstream.DisconnectInvalidToken)
		return nil
	})
	if err != nil {
		switch {
		case owner.Err() != nil:
			client.Disconnect(upstream.DisconnectShutdown)
		case errors.Is(err, sessionregistry.ErrInactive), errors.Is(err, sessionregistry.ErrInvalid):
			client.Disconnect(upstream.DisconnectInvalidToken)
		default:
			client.Disconnect(upstream.DisconnectServerError)
		}
		return nil
	}
	// Centrifuge serializes the connect and close callbacks for a physical client.
	// Centrifuge 对同一个物理客户端依次执行连接和关闭回调。
	client.OnDisconnect(func(upstream.DisconnectEvent) { registration.Release() })
	if ctx.Err() != nil || owner.Err() != nil {
		client.Disconnect(upstream.DisconnectShutdown)
		return nil
	}
	return registration
}
