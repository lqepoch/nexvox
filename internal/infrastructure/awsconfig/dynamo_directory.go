package awsconfig

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/config"

	"github.com/lqepoch/nexvox/internal/infrastructure/dynamo"
	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

// DynamoDirectory adds a read-only directory resolver to the two existing table adapters.
// DynamoDirectory 为现有的两张表适配器增加只读目录解析器。
type DynamoDirectory struct {
	adapters  Dynamo
	directory *dynamo.CognitoBindingResolver
	approval  preflight.ApprovedDynamoDirectoryTarget
}

// Adapters returns the existing table-scoped capabilities, never the raw client.
// Adapters 返回现有表作用域能力，不返回原始客户端。
func (d DynamoDirectory) Adapters() Dynamo { return d.adapters }

// Identity returns the exact directory and its detached approved verifier policy together.
// Identity 一并返回确切目录和独立复制的已获批准验证策略。
func (d DynamoDirectory) Identity() (*dynamo.CognitoBindingResolver, preflight.IssuerBinding, bool) {
	_, b, ok := d.approval.Value()
	return d.directory, b, ok
}

// NewDynamoDirectory constructs all three adapters using one guarded client without a provider probe.
// NewDynamoDirectory 使用同一个受控客户端构建三个适配器，不探测提供方。
func NewDynamoDirectory(ctx context.Context, approved preflight.ApprovedDynamoDirectoryTarget) (DynamoDirectory, error) {
	return newDynamoDirectory(ctx, approved, config.LoadDefaultConfig)
}

func newDynamoDirectory(ctx context.Context, approved preflight.ApprovedDynamoDirectoryTarget, load loadConfig) (DynamoDirectory, error) {
	target, b, ok := approved.Value()
	if !ok {
		return DynamoDirectory{}, ErrConfiguration
	}
	adapters, client, err := buildDynamo(ctx, target.Dynamo, load)
	if err != nil {
		return DynamoDirectory{}, err
	}
	directory, err := dynamo.NewCognitoBindingResolver(dynamo.CognitoBindingConfig{
		Issuer: b.Cognito.Issuer, Tenant: b.Tenant, Table: target.DirectoryTable, Timeout: target.Timeout,
	}, client)
	if err != nil || ctx.Err() != nil {
		return DynamoDirectory{}, ErrConfiguration
	}
	return DynamoDirectory{adapters: adapters, directory: directory, approval: approved}, nil
}
