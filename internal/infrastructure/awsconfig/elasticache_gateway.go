package awsconfig

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/config"

	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

// NewGatewayElastiCachePresigner binds the reviewed cache to the same reviewed EC2 workload as the identity store.
// It constructs only a signer and does not connect or attest readiness.
// NewGatewayElastiCachePresigner 将获准缓存绑定到与身份存储一致的获准 EC2 工作负载。
// 仅构建签名器，不连接或证明已就绪。
func NewGatewayElastiCachePresigner(owner context.Context, storage preflight.ApprovedDynamoGatewayTarget, cache preflight.ApprovedGatewayBrokerTarget) (*ElastiCachePresigner, error) {
	return newGatewayElastiCachePresigner(owner, storage, cache, config.LoadDefaultConfig)
}

func newGatewayElastiCachePresigner(owner context.Context, storage preflight.ApprovedDynamoGatewayTarget, cache preflight.ApprovedGatewayBrokerTarget, load loadConfig) (*ElastiCachePresigner, error) {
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
	return signer, nil
}
