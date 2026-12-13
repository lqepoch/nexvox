package awsconfig

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"

	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

func TestManagedGatewayBrokerRequiresSameReviewedStorageWorkload(t *testing.T) {
	cfg, review, original := dynamoFixture(t)
	d := preflight.DynamoGatewayTarget{
		Partition: original.Partition, Region: original.Region, Account: original.Account, Role: original.Role,
		AuthorityTable: original.AuthorityTable, DirectoryTable: "GatewayDirectory",
		Issuer: cfg.Issuers[0].Cognito.Issuer, Tenant: cfg.Issuers[0].Tenant, Timeout: time.Second,
	}
	gateway, err := preflight.ApproveDynamoGatewayTarget(cfg, review, d, d)
	if err != nil {
		t.Fatal(err)
	}
	b := preflight.GatewayBrokerTarget{
		Partition: d.Partition, Region: d.Region, Account: d.Account, Role: d.Role,
		Primary:          "master.fixture.abcdef.use1.cache.amazonaws.com:6379",
		ReplicationGroup: "fixture", User: "fixture-user", Namespace: "protected-world-fixture",
		Peers:   []netip.Prefix{netip.MustParsePrefix("10.8.1.0/24")},
		Connect: time.Second, IO: time.Second, Presence: time.Minute, Token: time.Second,
	}
	broker, err := preflight.ApproveGatewayBrokerTarget(cfg, review, b, b)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	load := func(context.Context, ...func(*config.LoadOptions) error) (aws.Config, error) {
		calls++
		return aws.Config{Region: d.Region, Credentials: syntheticGatewayCredentials{t, aws.CredentialSourceIMDS}}, nil
	}
	if p, err := newGatewayElastiCachePresigner(t.Context(), gateway, broker, load); err != nil || p == nil || calls != 1 {
		t.Fatalf("exact same-workload broker did not assemble without I/O: %v", err)
	}
	b.Role = "OtherApprovedRole"
	other, err := preflight.ApproveGatewayBrokerTarget(cfg, review, b, b)
	if err != nil {
		t.Fatal(err)
	}
	if p, err := newGatewayElastiCachePresigner(t.Context(), gateway, other, load); !errors.Is(err, ErrConfiguration) || p != nil || calls != 1 {
		t.Fatal("different reviewed workloads were composed or loaded")
	}
}
