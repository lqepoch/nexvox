// Package localfixture supports opt-in tests against a checksum-pinned owned loopback emulator.
// localfixture 为固定校验和的自有环回模拟器提供显式启用的测试夹具。
package localfixture

import (
	"context"
	"crypto/rand"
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
	"strconv"
	"testing"
	"time"
)

const fixtureRegion = "us-east-1"

type fixedResolver struct{ endpoint url.URL }

func (r fixedResolver) ResolveEndpoint(_ context.Context, params dynamodb.EndpointParameters) (smithyendpoints.Endpoint, error) {
	if params.Region == nil || *params.Region != fixtureRegion {
		return smithyendpoints.Endpoint{}, errors.New("unexpected local fixture region")
	}
	return smithyendpoints.Endpoint{URI: r.endpoint}, nil
}

type guardedTransport struct {
	host      string
	transport *http.Transport
}

func (g guardedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	u := req.URL
	if req.Method != http.MethodPost || u == nil || u.Host != g.host || u.Scheme != "http" || u.User != nil || u.Opaque != "" ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.RawPath != "" && u.RawPath != "/") ||
		(u.Path != "" && u.Path != "/") || (req.Host != "" && req.Host != g.host) {
		return nil, errors.New("DynamoDB fixture rejected a non-local endpoint")
	}
	return g.transport.RoundTrip(req)
}

func Client(port string) (*dynamodb.Client, func(), error) {
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 || strconv.FormatUint(n, 10) != port {
		return nil, nil, errors.New("DynamoDB fixture requires a canonical nonzero port")
	}
	host := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(n)).String()
	dialer := net.Dialer{Timeout: time.Second}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			if network != "tcp" || address != host {
				return nil, errors.New("DynamoDB fixture blocked a non-local dial")
			}
			return dialer.DialContext(ctx, "tcp4", host)
		},
	}
	// No credential or endpoint discovery, HTTP proxy, redirects, or TLS fallback.
	// 不使用凭证或端点发现、HTTP 代理、重定向或 TLS 回退。
	client := dynamodb.New(dynamodb.Options{
		Region: fixtureRegion, Retryer: aws.NopRetryer{},
		EndpointResolverV2: fixedResolver{endpoint: url.URL{Scheme: "http", Host: host}},
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "NEXVOXLOCALTEST", SecretAccessKey: "dummy-local-fixture-only", Source: "synthetic-local"}, nil
		}),
		HTTPClient: &http.Client{
			Transport:     guardedTransport{host: host, transport: transport},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Timeout:       4 * time.Second,
		},
	})
	return client, transport.CloseIdleConnections, nil
}

func Table(t *testing.T, ctx context.Context, client *dynamodb.Client) string {
	t.Helper()
	random := make([]byte, 8)
	if _, err := rand.Read(random); err != nil {
		t.Fatal(err)
	}
	table := "NexVoxLocalProof_" + hex.EncodeToString(random)
	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: &table,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: types.KeyTypeRange},
		},
		BillingMode: types.BillingModePayPerRequest,
	})
	if err != nil {
		t.Fatal(err)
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
