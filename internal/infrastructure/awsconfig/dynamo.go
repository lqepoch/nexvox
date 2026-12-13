// Package awsconfig builds explicitly scoped provider adapters without mounting or probing them.
// Package awsconfig 构建明确限定范围的提供方适配器，不挂载或探测。
package awsconfig

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/smithy-go/logging"

	"github.com/lqepoch/nexvox/internal/infrastructure/dynamo"
	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

const imdsHost = "169.254.169.254"

// ErrConfiguration does not disclose account, role, endpoint, or provider errors.
// ErrConfiguration 不泄露账号、角色、端点或提供方错误。
var ErrConfiguration = errors.New("DynamoDB workload configuration unavailable")

// Dynamo contains table-bound adapters. Construction is not a readiness or identity check.
// Dynamo 包含固定表名的适配器。构建不代表就绪或身份验证。
type Dynamo = dynamo.RuntimeTables

type loadConfig func(context.Context, ...func(*config.LoadOptions) error) (aws.Config, error)

// NewDynamo uses the official default credential chain with a standalone EC2-only contract.
// NewDynamo 使用官方默认凭证链，并限定为独立 EC2 契约。
// The operator must independently enforce the approved instance profile and platform trust before using it.
// 操作方在使用前必须独立落实获准的实例配置角色和平台信任。
func NewDynamo(ctx context.Context, approved preflight.ApprovedDynamoTarget) (Dynamo, error) {
	return newDynamo(ctx, approved, config.LoadDefaultConfig)
}

func newDynamo(ctx context.Context, approved preflight.ApprovedDynamoTarget, load loadConfig) (Dynamo, error) {
	target, ok := approved.Value()
	if !ok {
		return Dynamo{}, ErrConfiguration
	}
	adapters, _, err := buildDynamo(ctx, target, load)
	return adapters, err
}

func buildDynamo(ctx context.Context, target preflight.DynamoTarget, load loadConfig) (Dynamo, *dynamodb.Client, error) {
	client, err := guardedDynamoClient(ctx, target.Region, target.Role, load)
	if err != nil {
		return Dynamo{}, nil, err
	}
	adapters, err := dynamo.NewRuntimeTables(client, target.AuthorityTable, target.MessageTable)
	if err != nil {
		return Dynamo{}, nil, ErrConfiguration
	}
	return adapters, client, nil
}

func guardedDynamoClient(ctx context.Context, region, role string, load loadConfig) (*dynamodb.Client, error) {
	sdk, err := guardedStandaloneSDK(ctx, region, role, load)
	if err != nil {
		return nil, err
	}
	return dynamoClient(sdk, region), nil
}

func guardedStandaloneSDK(ctx context.Context, region, role string, load loadConfig) (aws.Config, error) {
	if ctx == nil || ctx.Err() != nil || load == nil {
		return aws.Config{}, ErrConfiguration
	}
	metadata := guardedHTTP(func(r *http.Request) bool { return allowIMDS(r, role) })
	sdk, err := load(ctx,
		config.WithRegion(region), config.WithDefaultsMode(aws.DefaultsModeStandard),
		config.WithAccountIDEndpointMode(aws.AccountIDEndpointModeDisabled),
		config.WithEndpointDiscovery(aws.EndpointDiscoveryDisabled),
		config.WithSharedConfigFiles([]string{}), config.WithSharedCredentialsFiles([]string{}),
		config.WithEC2IMDSEndpoint("http://"+imdsHost),
		config.WithHTTPClient(metadata), config.WithClientLogMode(0), config.WithLogger(logging.Nop{}),
	)
	if err != nil || ctx.Err() != nil || sdk.Region != region {
		return aws.Config{}, ErrConfiguration
	}
	source, ok := sdk.Credentials.(interface{ ProviderSources() []aws.CredentialSource })
	if !ok {
		return aws.Config{}, ErrConfiguration
	}
	available := source.ProviderSources()
	if len(available) != 1 || available[0] != aws.CredentialSourceIMDS {
		return aws.Config{}, ErrConfiguration
	}

	return sdk, nil
}

func dynamoClient(sdk aws.Config, region string) *dynamodb.Client {
	host := "dynamodb." + region + ".amazonaws.com"
	return dynamodb.NewFromConfig(sdk, func(o *dynamodb.Options) {
		o.Region = region
		o.BaseEndpoint, o.EndpointResolver = nil, nil
		o.EndpointResolverV2 = dynamodb.NewDefaultEndpointResolverV2()
		o.AccountIDEndpointMode = aws.AccountIDEndpointModeDisabled
		o.EndpointDiscovery.EnableEndpointDiscovery = aws.EndpointDiscoveryDisabled
		o.EndpointOptions.UseDualStackEndpoint = aws.DualStackEndpointStateDisabled
		o.EndpointOptions.UseFIPSEndpoint = aws.FIPSEndpointStateDisabled
		o.HTTPClient = guardedHTTP(func(r *http.Request) bool {
			return r.URL.Scheme == "https" && r.URL.Host == host && (r.Host == "" || r.Host == host) &&
				r.Method == http.MethodPost && r.URL.Path == "/" && r.URL.RawPath == "" && r.URL.RawQuery == "" && !r.URL.ForceQuery
		})
	})
}

func allowIMDS(r *http.Request, role string) bool {
	if r.URL.Scheme != "http" || r.URL.Host != imdsHost || (r.Host != "" && r.Host != imdsHost) ||
		r.URL.RawQuery != "" || r.URL.ForceQuery || r.URL.RawPath != "" {
		return false
	}
	const path = "/latest/meta-data/iam/security-credentials/"
	return r.Method == http.MethodPut && r.URL.Path == "/latest/api/token" ||
		r.Method == http.MethodGet && r.Header.Get("X-Aws-Ec2-Metadata-Token") != "" &&
			(r.URL.Path == path || r.URL.Path == strings.TrimSuffix(path, "/") || r.URL.Path == path+role)
}

type guardedTransport struct {
	allow func(*http.Request) bool
	next  http.RoundTripper
}

func (t guardedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r == nil || r.URL == nil || r.URL.User != nil || r.URL.Opaque != "" || r.URL.Fragment != "" || !t.allow(r) {
		return nil, ErrConfiguration
	}
	return t.next.RoundTrip(r)
}

func guardedHTTP(allow func(*http.Request) bool) *http.Client {
	transport := &http.Transport{
		DialContext:       (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig:   &tls.Config{MinVersion: tls.VersionTLS12},
		ForceAttemptHTTP2: true, IdleConnTimeout: 60 * time.Second, TLSHandshakeTimeout: 2 * time.Second,
	}
	return &http.Client{
		Transport: guardedTransport{allow: allow, next: transport}, Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}
