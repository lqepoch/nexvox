package awsconfig

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/centrifugal/centrifuge"

	"github.com/lqepoch/nexvox/internal/platform/preflight"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

// NewManagedGatewayBroker binds the reviewed cache to the same reviewed EC2 workload as the identity store.
// It constructs a broker owner and does not connect or attest readiness.
// NewManagedGatewayBroker 将获准缓存绑定到与身份存储一致的获准 EC2 工作负载。
// 仅构建中间件所有者，不连接或证明已就绪。
func NewManagedGatewayBroker(owner context.Context, storage preflight.ApprovedDynamoGatewayTarget, cache preflight.ApprovedGatewayBrokerTarget) (*valkey.ProtectedManagedGateway, error) {
	return newManagedGatewayBroker(owner, storage, cache, config.LoadDefaultConfig)
}

func newManagedGatewayBroker(owner context.Context, storage preflight.ApprovedDynamoGatewayTarget, cache preflight.ApprovedGatewayBrokerTarget, load loadConfig) (*valkey.ProtectedManagedGateway, error) {
	p, _, storeOK := storage.Value()
	b, brokerOK := cache.Value()
	if !storeOK || !brokerOK || p.Partition != b.Partition || p.Region != b.Region || p.Account != b.Account || p.Role != b.Role {
		return nil, ErrConfiguration
	}
	sdk, err := guardedStandaloneSDK(owner, b.Region, b.Role, load)
	if err != nil {
		return nil, ErrConfiguration
	}
	signer, err := NewElastiCachePresigner(ElastiCacheScope{ReplicationGroup: b.ReplicationGroup, User: b.User, Region: b.Region}, sdk.Credentials, b.Token)
	if err != nil {
		return nil, ErrConfiguration
	}
	return valkey.NewProtectedManagedGateway(owner, cache, func(ctx context.Context) (centrifuge.RedisAuthCredentials, time.Time, error) {
		token, err := signer.Token(ctx)
		if err != nil {
			return centrifuge.RedisAuthCredentials{}, time.Time{}, err
		}
		return centrifuge.RedisAuthCredentials{
			Username: token.Username, Password: token.Password(), RefreshAfter: token.RefreshAfter,
		}, token.ExpiresAt, nil
	})
}
