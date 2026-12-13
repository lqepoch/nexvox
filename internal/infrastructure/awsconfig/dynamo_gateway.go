package awsconfig

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/config"

	"github.com/lqepoch/nexvox/internal/infrastructure/dynamo"
	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

// NewDynamoGateway constructs the approved gateway's authority and directory adapters.
// It does not fetch credentials, probe the tables, or attest the principal.
// NewDynamoGateway 组装获准网关的会话权威和目录适配器。
// 不读取凭证、探测数据表或证明调用者身份。
func NewDynamoGateway(ctx context.Context, approval preflight.ApprovedDynamoGatewayTarget) (dynamo.GatewayTables, preflight.IssuerBinding, error) {
	return newDynamoGateway(ctx, approval, config.LoadDefaultConfig)
}

func newDynamoGateway(ctx context.Context, approval preflight.ApprovedDynamoGatewayTarget, load loadConfig) (dynamo.GatewayTables, preflight.IssuerBinding, error) {
	target, binding, ok := approval.Value()
	if !ok {
		return dynamo.GatewayTables{}, preflight.IssuerBinding{}, ErrConfiguration
	}
	client, err := guardedDynamoClient(ctx, target.Region, target.Role, load)
	if err != nil {
		return dynamo.GatewayTables{}, preflight.IssuerBinding{}, ErrConfiguration
	}
	tables, err := dynamo.NewGatewayTables(client, target.AuthorityTable, dynamo.CognitoBindingConfig{
		Issuer: binding.Cognito.Issuer, Tenant: binding.Tenant, Table: target.DirectoryTable, Timeout: target.Timeout,
	})
	if err != nil || ctx.Err() != nil {
		return dynamo.GatewayTables{}, preflight.IssuerBinding{}, ErrConfiguration
	}
	return tables, binding, nil
}
