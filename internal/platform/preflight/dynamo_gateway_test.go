package preflight

import (
	"errors"
	"testing"
	"time"
)

func TestApproveDynamoGatewayRequiresExactTwoTableScope(t *testing.T) {
	c, a := fixture(t)
	p := DynamoGatewayTarget{
		Partition: "aws", Region: c.Deployment.Region, Account: "123456789012", Role: "GatewayRole",
		AuthorityTable: "SyntheticAuthority", DirectoryTable: "SyntheticDirectory",
		Issuer: c.Issuers[0].Cognito.Issuer, Tenant: c.Issuers[0].Tenant, Timeout: time.Second,
	}
	seal, err := ApproveDynamoGatewayTarget(c, a, p, p)
	got, binding, ok := seal.Value()
	if err != nil || !ok || got != p || binding.Tenant != p.Tenant || binding.Cognito.Issuer != p.Issuer {
		t.Fatalf("exact gateway approval did not project the same issuer and tables: %v", err)
	}
	for _, tc := range []struct {
		name string
		edit func(*DynamoGatewayTarget, *DynamoGatewayTarget)
		want error
	}{
		{"role differs from approval", func(p, _ *DynamoGatewayTarget) { p.Role = "OtherRole" }, ErrDynamoTarget},
		{"authority aliases directory", func(p, a *DynamoGatewayTarget) { p.DirectoryTable = p.AuthorityTable; *a = *p }, ErrDynamoTarget},
		{"missing region", func(p, a *DynamoGatewayTarget) { p.Region = ""; *a = *p }, ErrDynamoTarget},
		{"invalid issuer", func(p, a *DynamoGatewayTarget) { p.Issuer = "https://foreign.invalid"; *a = *p }, ErrIssuers},
	} {
		t.Run(tc.name, func(t *testing.T) {
			candidate, approval := p, p
			tc.edit(&candidate, &approval)
			v, err := ApproveDynamoGatewayTarget(c, a, candidate, approval)
			if _, _, ok := v.Value(); !errors.Is(err, tc.want) || ok {
				t.Fatalf("unapproved gateway exposed a binding: %v", err)
			}
		})
	}
}
