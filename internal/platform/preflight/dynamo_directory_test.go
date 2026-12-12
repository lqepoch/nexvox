package preflight

import (
	"errors"
	"testing"
	"time"
)

func TestApproveDynamoDirectoryIsOneExactBinding(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Config, *Approval, *DynamoDirectoryTarget, *DynamoDirectoryTarget)
		want error
	}{
		{"normal", func(*Config, *Approval, *DynamoDirectoryTarget, *DynamoDirectoryTarget) {}, nil},
		{"approved alternate canonical issuer form", func(c *Config, a *Approval, p, q *DynamoDirectoryTarget) {
			p.Issuer = "https://issuer-cognito-idp.us-east-1.amazonaws.com/us-east-1_SyntheticA"
			c.Issuers[0].Cognito.Issuer = p.Issuer
			a.Issuers[0].Cognito.Issuer = p.Issuer
			*q = *p
		}, nil},
		{"foreign approval", func(_ *Config, _ *Approval, _ *DynamoDirectoryTarget, q *DynamoDirectoryTarget) {
			q.Dynamo.Account = "987654321098"
		}, ErrDynamoTarget},
		{"directory not approved", func(_ *Config, _ *Approval, _ *DynamoDirectoryTarget, q *DynamoDirectoryTarget) {
			q.DirectoryTable = "OtherDirectory"
		}, ErrDynamoTarget},
		{"directory aliases authority", func(_ *Config, _ *Approval, p, q *DynamoDirectoryTarget) {
			p.DirectoryTable = p.Dynamo.AuthorityTable
			*q = *p
		}, ErrDynamoTarget},
		{"directory aliases messages", func(_ *Config, _ *Approval, p, q *DynamoDirectoryTarget) {
			p.DirectoryTable = p.Dynamo.MessageTable
			*q = *p
		}, ErrDynamoTarget},
		{"directory is not a literal table", func(_ *Config, _ *Approval, p, q *DynamoDirectoryTarget) {
			p.DirectoryTable = "https://directory.invalid"
			*q = *p
		}, ErrDynamoTarget},
		{"directory over authority budget", func(_ *Config, _ *Approval, p, q *DynamoDirectoryTarget) {
			p.Timeout = time.Second + time.Nanosecond
			*q = *p
		}, ErrDynamoTarget},
		{"directory over adapter budget", func(c *Config, a *Approval, p, q *DynamoDirectoryTarget) {
			c.Timeouts.Authority = 4 * time.Second
			a.Timeouts.Max.Authority = 4 * time.Second
			p.Timeout = 4 * time.Second
			*q = *p
		}, ErrDynamoTarget},
		{"missing authority budget", func(_ *Config, _ *Approval, p, q *DynamoDirectoryTarget) { p.Timeout = 0; *q = *p }, ErrDynamoTarget},
		{"tenant cannot redirect binding", func(c *Config, _ *Approval, p, q *DynamoDirectoryTarget) {
			p.Tenant = tenantFor(t, "other-tenant")
			*q = *p
		}, ErrIssuers},
		{"selected alias cannot redirect binding", func(_ *Config, _ *Approval, p, q *DynamoDirectoryTarget) {
			p.Issuer = "https://issuer-cognito-idp.us-east-1.amazonaws.com/us-east-1_SyntheticA"
			*q = *p
		}, ErrIssuers},
		{"approved pool outside workload region", func(c *Config, a *Approval, p, q *DynamoDirectoryTarget) {
			p.Issuer = "https://cognito-idp.us-west-2.amazonaws.com/us-west-2_Synthetic"
			c.Issuers[0].Cognito.Issuer = p.Issuer
			a.Issuers[0].Cognito.Issuer = p.Issuer
			*q = *p
		}, ErrIssuers},
		{"requires complete deployment approval", func(_ *Config, a *Approval, _ *DynamoDirectoryTarget, _ *DynamoDirectoryTarget) { a.ListenerPort = 0 }, ErrListener},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, a := fixture(t)
			p := DynamoDirectoryTarget{
				Dynamo: DynamoTarget{"aws", "us-east-1", "123456789012", "SyntheticRole", "SyntheticAuthority", "SyntheticMessages"},
				Issuer: c.Issuers[0].Cognito.Issuer, Tenant: c.Issuers[0].Tenant, DirectoryTable: "SyntheticDirectory", Timeout: time.Second,
			}
			q := p
			tc.edit(&c, &a, &p, &q)
			seal, err := ApproveDynamoDirectoryTarget(c, a, p, q)
			v, b, ok := seal.Value()
			if !errors.Is(err, tc.want) || ok != (tc.want == nil) {
				t.Fatalf("unexpected exact approval: %v %v", ok, err)
			}
			if !ok {
				if v != (DynamoDirectoryTarget{}) || b.Tenant.String() != "" {
					t.Fatal("rejected plan leaked capability")
				}
				return
			}
			if v != p || b.Tenant != p.Tenant || b.Cognito.Issuer != p.Issuer {
				t.Fatal("projection changed approved values")
			}
			c.Issuers[0].Cognito.RequiredScopes[0] = "candidate-changed"
			a.Issuers[0].Cognito.RequiredScopes[0] = "approval-changed"
			b.Cognito.RequiredScopes[0] = "caller-changed"
			_, fresh, _ := seal.Value()
			if fresh.Cognito.RequiredScopes[0] != "chat/read" {
				t.Fatal("approved scopes alias mutable storage")
			}
		})
	}
}
