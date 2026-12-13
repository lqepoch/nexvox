// Package localfixture supports opt-in tests against a checksum-pinned owned loopback emulator.
// localfixture 为固定校验和的自有环回模拟器提供显式启用的测试夹具。
package localfixture

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	smithyendpoints "github.com/aws/smithy-go/endpoints"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

const fixtureRegion = "us-east-1"
const emulatorHTTPTimeout = 4 * time.Second

type fixedResolver struct{ endpoint url.URL }

func (r fixedResolver) ResolveEndpoint(_ context.Context, params dynamodb.EndpointParameters) (smithyendpoints.Endpoint, error) {
	if params.Region == nil || *params.Region != fixtureRegion {
		return smithyendpoints.Endpoint{}, errors.New("unexpected local fixture region")
	}
	return smithyendpoints.Endpoint{URI: r.endpoint}, nil
}

type guardedTransport struct {
	host      string
	scheme    string
	transport *http.Transport
}

func (g guardedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	u := req.URL
	scheme := g.scheme
	if scheme == "" {
		scheme = "http"
	}
	if req.Method != http.MethodPost || u == nil || u.Host != g.host || u.Scheme != scheme || u.User != nil || u.Opaque != "" ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.RawPath != "" && u.RawPath != "/") ||
		(u.Path != "" && u.Path != "/") || (req.Host != "" && req.Host != g.host) {
		return nil, errors.New("DynamoDB fixture rejected a non-local endpoint")
	}
	return g.transport.RoundTrip(req)
}

func fixtureHost(port string) (string, error) {
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 || strconv.FormatUint(n, 10) != port {
		return "", errors.New("DynamoDB fixture requires a canonical nonzero port")
	}
	return netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(n)).String(), nil
}

func directTransport(host string, tlsConfig *tls.Config) *http.Transport {
	dialer := net.Dialer{Timeout: time.Second}
	return &http.Transport{
		TLSClientConfig: tlsConfig,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			if network != "tcp" || address != host {
				return nil, errors.New("DynamoDB fixture blocked a non-local dial")
			}
			return dialer.DialContext(ctx, "tcp4", host)
		},
	}
}

func Client(port string) (*dynamodb.Client, func(), error) {
	host, err := fixtureHost(port)
	if err != nil {
		return nil, nil, err
	}
	scheme := "http"
	credentials := aws.Credentials{AccessKeyID: "NEXVOXLOCALTEST", SecretAccessKey: "dummy-local-fixture-only", Source: "synthetic-local"}
	if dir, explicit := os.LookupEnv(AWSEmulatorDirEnv); explicit {
		if !filepath.IsAbs(dir) || filepath.Base(filepath.Clean(dir)) != port {
			return nil, nil, errors.New("AWS Emulator state port does not match the test endpoint")
		}
		emulator, err := OpenAWSEmulator(context.Background(), dir)
		if err != nil {
			return nil, nil, err
		}
		return dynamodb.NewFromConfig(emulator.SDK()), emulator.Close, nil
	}
	transport := directTransport(host, nil)
	// No credential or endpoint discovery, HTTP proxy, redirects, or TLS fallback.
	// 不使用凭证或端点发现、HTTP 代理、重定向或 TLS 回退。
	client := dynamodb.New(dynamodb.Options{
		Region: fixtureRegion, Retryer: aws.NopRetryer{},
		EndpointResolverV2: fixedResolver{endpoint: url.URL{Scheme: scheme, Host: host}},
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return credentials, nil
		}),
		HTTPClient: &http.Client{
			Transport:     guardedTransport{host: host, scheme: scheme, transport: transport},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Timeout:       emulatorHTTPTimeout,
		},
	})
	return client, transport.CloseIdleConnections, nil
}

func Table(t *testing.T, ctx context.Context, client *dynamodb.Client) string {
	t.Helper()
	return tableWithStream(t, ctx, client, "NexVoxLocalProof_", nil)
}

// PrivateTestTable owns a disposable table admitted by the explicit private command fixture.
// PrivateTestTable 管理显式私信命令测试接受的一次性数据表。
func PrivateTestTable(t *testing.T, ctx context.Context, client *dynamodb.Client) string {
	t.Helper()
	if os.Getenv(AWSEmulatorDirEnv) == "" {
		t.Fatal("the owned private test table requires AWS Emulator")
	}
	return tableWithStream(t, ctx, client, "nexvox-private-test-", nil)
}

// PrivateInboxTable provisions a disposable table and its keys-only conversation index.
// PrivateInboxTable 配置一次性数据表及其仅包含键的会话索引。
func PrivateInboxTable(t *testing.T, ctx context.Context, client *dynamodb.Client, name, partition, order string) string {
	t.Helper()
	if os.Getenv(AWSEmulatorDirEnv) == "" || name == "" || partition == "" || order == "" {
		t.Fatal("the inbox index requires an explicitly owned AWS Emulator table")
	}
	index := types.GlobalSecondaryIndex{
		IndexName: &name,
		KeySchema: []types.KeySchemaElement{
			{AttributeName: &partition, KeyType: types.KeyTypeHash},
			{AttributeName: &order, KeyType: types.KeyTypeRange},
		},
		Projection: &types.Projection{ProjectionType: types.ProjectionTypeKeysOnly},
	}
	return tableWithStream(t, ctx, client, "nexvox-private-test-", nil, index)
}

// TableWithGenerationStream owns one emulator table with both stream images enabled.
// TableWithGenerationStream 管理一张开启流旧镜像及新镜像的模拟器数据表。
func TableWithGenerationStream(t *testing.T, ctx context.Context, client *dynamodb.Client) string {
	t.Helper()
	if os.Getenv(AWSEmulatorDirEnv) == "" {
		t.Fatal("the owned generation stream requires AWS Emulator")
	}
	return tableWithStream(t, ctx, client, "NexVoxLocalProof_", &types.StreamSpecification{
		StreamEnabled: aws.Bool(true), StreamViewType: types.StreamViewTypeNewAndOldImages,
	})
}

func tableWithStream(t *testing.T, ctx context.Context, client *dynamodb.Client, prefix string, stream *types.StreamSpecification, indexes ...types.GlobalSecondaryIndex) string {
	t.Helper()
	random := make([]byte, 8)
	if _, err := rand.Read(random); err != nil {
		t.Fatal(err)
	}
	table := prefix + hex.EncodeToString(random)
	input := &dynamodb.CreateTableInput{
		TableName: &table,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: types.KeyTypeRange},
		},
		BillingMode: types.BillingModePayPerRequest, StreamSpecification: stream, GlobalSecondaryIndexes: indexes,
	}
	for _, index := range indexes {
		for _, key := range index.KeySchema {
			input.AttributeDefinitions = append(input.AttributeDefinitions, types.AttributeDefinition{
				AttributeName: key.AttributeName, AttributeType: types.ScalarAttributeTypeS,
			})
		}
	}
	_, err := client.CreateTable(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	if _, explicit := os.LookupEnv(AWSEmulatorDirEnv); explicit {
		waiter := dynamodb.NewTableExistsWaiter(client, func(o *dynamodb.TableExistsWaiterOptions) {
			o.MinDelay, o.MaxDelay = 100*time.Millisecond, 400*time.Millisecond
		})
		if err := waiter.Wait(ctx, &dynamodb.DescribeTableInput{TableName: &table}, 8*time.Second); err != nil {
			t.Fatal("owned AWS Emulator table did not become ACTIVE")
		}
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, err := client.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &table})
		if err != nil {
			t.Errorf("delete synthetic local table: %v", err)
		}
	})
	return table
}
