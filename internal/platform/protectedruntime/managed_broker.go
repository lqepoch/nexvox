package protectedruntime

import (
	"context"
	"time"

	"github.com/lqepoch/nexvox/internal/infrastructure/awsconfig"
	"github.com/lqepoch/nexvox/internal/platform/preflight"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

// NewManagedGatewayBroker binds the approved signer to the transport without starting a listener.
// NewManagedGatewayBroker 将获准签名器绑定到传输，不启动监听器。
func NewManagedGatewayBroker(owner context.Context, storage preflight.ApprovedDynamoGatewayTarget, cache preflight.ApprovedGatewayBrokerTarget) (*valkey.ProtectedManagedGateway, error) {
	signer, err := awsconfig.NewGatewayElastiCachePresigner(owner, storage, cache)
	if err != nil {
		return nil, ErrConfig
	}
	return valkey.NewProtectedManagedGateway(owner, cache, func(ctx context.Context) (string, string, time.Time, time.Time, error) {
		token, err := signer.Token(ctx)
		return token.Username, token.Password(), token.RefreshAfter, token.ExpiresAt, err
	})
}
