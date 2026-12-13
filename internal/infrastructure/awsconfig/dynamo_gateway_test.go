package awsconfig

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"

	"github.com/lqepoch/nexvox/internal/infrastructure/dynamo"
	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

type syntheticGatewayCredentials struct {
	t      *testing.T
	source aws.CredentialSource
}

func (p syntheticGatewayCredentials) ProviderSources() []aws.CredentialSource {
	return []aws.CredentialSource{p.source}
}

func (p syntheticGatewayCredentials) Retrieve(context.Context) (aws.Credentials, error) {
	p.t.Error("gateway construction must not retrieve credentials")
	return aws.Credentials{}, ErrConfiguration
}

func TestGatewayBuildsOnlyApprovedAuthorityAndDirectory(t *testing.T) {
	c, a, d := dynamoFixture(t)
	p := preflight.DynamoGatewayTarget{
		Partition: d.Partition, Region: d.Region, Account: d.Account, Role: d.Role,
		AuthorityTable: d.AuthorityTable, DirectoryTable: "SyntheticDirectory",
		Issuer: c.Issuers[0].Cognito.Issuer, Tenant: c.Issuers[0].Tenant, Timeout: time.Second,
	}
	token, err := preflight.ApproveDynamoGatewayTarget(c, a, p, p)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		region string
		source aws.CredentialSource
		ok     bool
	}{
		{"scoped load", p.Region, aws.CredentialSourceIMDS, true},
		{"wrong region", "us-west-2", aws.CredentialSourceIMDS, false},
		{"ambient credentials", p.Region, aws.CredentialSourceEnvVars, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			load := func(context.Context, ...func(*config.LoadOptions) error) (aws.Config, error) {
				return aws.Config{Region: tc.region, Credentials: syntheticGatewayCredentials{t, tc.source}}, nil
			}
			tables, binding, err := newDynamoGateway(t.Context(), token, load)
			if !tc.ok {
				if !errors.Is(err, ErrConfiguration) || tables != (dynamo.GatewayTables{}) || binding.Tenant.String() != "" {
					t.Fatal("rejected gateway exposed a partial graph")
				}
				return
			}
			if err != nil || tables.Authority == nil || tables.Directory == nil || tables.Subscriptions == nil ||
				binding.Tenant != p.Tenant || binding.Cognito.Issuer != p.Issuer {
				t.Fatalf("approved gateway was not assembled: %v", err)
			}
		})
	}
	invalid, _, err := newDynamoGateway(t.Context(), preflight.ApprovedDynamoGatewayTarget{},
		func(context.Context, ...func(*config.LoadOptions) error) (aws.Config, error) {
			t.Fatal("unapproved candidate called SDK loader")
			return aws.Config{}, ErrConfiguration
		})
	if !errors.Is(err, ErrConfiguration) || invalid != (dynamo.GatewayTables{}) {
		t.Fatal("unapproved candidate did not fail closed")
	}
}
