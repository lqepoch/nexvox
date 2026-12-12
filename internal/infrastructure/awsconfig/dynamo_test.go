package awsconfig

import (
	"context"
	"errors"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

func dynamoFixture(t *testing.T) (preflight.Config, preflight.Approval, preflight.DynamoTarget) {
	t.Helper()
	tenant, err := channel.ParseTenantID("synthetic-tenant")
	if err != nil {
		t.Fatal(err)
	}
	d := preflight.Deployment{Profile: preflight.Standalone, Region: "us-east-1"}
	b := []preflight.IssuerBinding{{Tenant: tenant, Cognito: cognito.Config{
		Issuer: "https://cognito-idp.us-east-1.amazonaws.com/us-east-1_Synthetic", ClientID: "synthetic",
		Audience: "https://chat.example.invalid", RequiredScopes: []string{"chat/read"}, MaxKeyAge: time.Minute,
	}}}
	limits := preflight.Timeouts{ReadHeader: time.Second, ReadRequest: 2 * time.Second, Write: 2 * time.Second, Idle: 4 * time.Second, Authority: time.Second, Drain: 5 * time.Second}
	c := preflight.Config{Deployment: d, ListenAddress: "10.0.0.2:8443", TLS: preflight.CustomerEdgeTLS,
		PublicWSSOrigin: "wss://chat.example.invalid", Issuers: b, Timeouts: limits}
	a := preflight.Approval{Deployment: d, ListenerPort: 8443, PrivateNetworks: []netip.Prefix{netip.MustParsePrefix("10.0.0.0/24")},
		TLS: c.TLS, PublicWSSOrigin: c.PublicWSSOrigin, Issuers: b, Timeouts: preflight.TimeoutBounds{Min: limits, Max: limits}}
	p := preflight.DynamoTarget{Partition: "aws", Region: d.Region, Account: "123456789012", Role: "SyntheticRole", AuthorityTable: "SyntheticAuthority", MessageTable: "SyntheticMessages"}
	return c, a, p
}

func approvedFixture(t *testing.T) preflight.ApprovedDynamoTarget {
	t.Helper()
	c, a, p := dynamoFixture(t)
	token, err := preflight.ApproveDynamoTarget(c, a, p, p)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

// Start the official loader in a scrubbed child. Construct providers but never call Retrieve or an AWS API.
// 在清理过的子进程启动官方加载器，仅构建提供器，不读取凭证或调用 AWS API。
func TestOfficialConfigConstruction(t *testing.T) {
	if mode := os.Getenv("NEXVOX_SYNTHETIC_DYNAMO_TEST_MODE"); mode != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var attempted atomic.Bool
		noDial := &http.Client{Transport: testRoundTripper(func(*http.Request) (*http.Response, error) {
			attempted.Store(true)
			return nil, ErrConfiguration
		})}
		rt, err := newDynamo(ctx, approvedFixture(t), func(ctx context.Context, opts ...func(*config.LoadOptions) error) (aws.Config, error) {
			return config.LoadDefaultConfig(ctx, append(opts, config.WithHTTPClient(noDial))...)
		})
		if attempted.Load() {
			t.Fatal("official constructor unexpectedly attempted provider I/O")
		}
		if mode == "static" {
			if rt != (Dynamo{}) || !errors.Is(err, ErrConfiguration) {
				t.Fatal("non-role credential source not rejected")
			}
			return
		}
		if err != nil || rt.Authority == nil || rt.Messages == nil {
			t.Fatalf("construct without provider I/O: %v", err)
		}
		return
	}
	for _, mode := range []string{"role", "static"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestOfficialConfigConstruction$")
			cmd.Env = []string{"NEXVOX_SYNTHETIC_DYNAMO_TEST_MODE=" + mode, "HOME=" + t.TempDir(),
				"AWS_REGION=us-west-2", "AWS_DEFAULT_REGION=us-west-1",
				"AWS_ENDPOINT_URL_DYNAMODB=https://not-a-real-endpoint.invalid",
				"AWS_ENABLE_ENDPOINT_DISCOVERY=true", "AWS_USE_FIPS_ENDPOINT=true", "AWS_USE_DUALSTACK_ENDPOINT=true"}
			if mode == "static" {
				cmd.Env = append(cmd.Env, "AWS_ACCESS_KEY_ID=synthetic-access", "AWS_SECRET_ACCESS_KEY=synthetic-not-a-secret")
			}
			if output, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("isolated official loader: %v: %s", err, output)
			}
		})
	}
}

func TestNoLoaderForUnapprovedOrCanceled(t *testing.T) {
	c, cancel := context.WithCancel(context.Background())
	cancel()
	fail := func(context.Context, ...func(*config.LoadOptions) error) (aws.Config, error) {
		t.Fatal("unapproved or canceled request reached loader")
		return aws.Config{}, nil
	}
	for _, tc := range []struct {
		ctx    context.Context
		target preflight.ApprovedDynamoTarget
	}{
		{context.Background(), preflight.ApprovedDynamoTarget{}}, {c, approvedFixture(t)},
	} {
		if out, err := newDynamo(tc.ctx, tc.target, fail); out != (Dynamo{}) || !errors.Is(err, ErrConfiguration) {
			t.Fatal("unexpected successful factory")
		}
	}
}

type testRoundTripper func(*http.Request) (*http.Response, error)

func (f testRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDynamoUsesCanonicalEndpointAndNoDiscovery(t *testing.T) {
	poisoned := "https://not-an-endpoint.invalid"
	client := dynamoClient(aws.Config{Region: "us-west-2", BaseEndpoint: &poisoned,
		EndpointResolver: aws.EndpointResolverFunc(func(string, string) (aws.Endpoint, error) {
			t.Fatal("legacy resolver used")
			return aws.Endpoint{}, nil
		}),
		AccountIDEndpointMode: aws.AccountIDEndpointModeRequired,
	}, "us-east-1")
	o := client.Options()
	if o.Region != "us-east-1" || o.BaseEndpoint != nil || o.EndpointResolver != nil ||
		o.AccountIDEndpointMode != aws.AccountIDEndpointModeDisabled || o.EndpointDiscovery.EnableEndpointDiscovery != aws.EndpointDiscoveryDisabled ||
		o.EndpointOptions.UseFIPSEndpoint != aws.FIPSEndpointStateDisabled || o.EndpointOptions.UseDualStackEndpoint != aws.DualStackEndpointStateDisabled {
		t.Fatal("ambient route retained")
	}
	ep, err := o.EndpointResolverV2.ResolveEndpoint(context.Background(), dynamodb.EndpointParameters{Region: &o.Region})
	if err != nil || ep.URI.Host != "dynamodb.us-east-1.amazonaws.com" || ep.URI.Scheme != "https" {
		t.Fatal("noncanonical provider endpoint")
	}
	httpClient := o.HTTPClient.(*http.Client)
	transport := httpClient.Transport.(guardedTransport)
	native := transport.next.(*http.Transport)
	if native.Proxy != nil || native.TLSClientConfig.InsecureSkipVerify || httpClient.CheckRedirect(nil, nil) != http.ErrUseLastResponse {
		t.Fatal("transport trust policy widened")
	}
	hits := 0
	transport.next = testRoundTripper(func(*http.Request) (*http.Response, error) { hits++; return &http.Response{StatusCode: 200}, nil })
	for _, url := range []string{"https://dynamodb.us-east-1.amazonaws.com/", "https://dynamodb.us-west-2.amazonaws.com/", "https://dynamodb.us-east-1.amazonaws.com:8443/", "https://not-an-endpoint.invalid/", "http://dynamodb.us-east-1.amazonaws.com/", "https://dynamodb.us-east-1.amazonaws.com/?", "https://dynamodb.us-east-1.amazonaws.com/extra"} {
		req, err := http.NewRequest(http.MethodPost, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, err = transport.RoundTrip(req)
		if (err == nil) != (url == "https://dynamodb.us-east-1.amazonaws.com/") {
			t.Fatal("unexpected exact route decision")
		}
	}
	if hits != 1 {
		t.Fatal("wrong bounded transport count")
	}
}

func TestIMDSContractRequiresTokenAndApprovedRole(t *testing.T) {
	for _, tc := range []struct {
		method, url string
		token, want bool
	}{
		{"PUT", "http://169.254.169.254/latest/api/token", false, true},
		{"GET", "http://169.254.169.254/latest/meta-data/iam/security-credentials/", true, true},
		{"GET", "http://169.254.169.254/latest/meta-data/iam/security-credentials/SyntheticRole", true, true},
		{"GET", "http://169.254.169.254/latest/meta-data/iam/security-credentials/SyntheticRole", false, false},
		{"GET", "http://169.254.169.254/latest/meta-data/iam/security-credentials/Other", true, false},
		{"GET", "http://169.254.169.254/latest/dynamic/instance-identity/document", true, false},
		{"GET", "http://127.0.0.1/latest/meta-data/iam/security-credentials/SyntheticRole", true, false},
	} {
		r, err := http.NewRequest(tc.method, tc.url, nil)
		if err != nil {
			t.Fatal(err)
		}
		if tc.token {
			r.Header.Set("X-Aws-Ec2-Metadata-Token", "synthetic-only")
		}
		if allowIMDS(r, "SyntheticRole") != tc.want {
			t.Fatal("unexpected metadata route decision")
		}
	}
}
