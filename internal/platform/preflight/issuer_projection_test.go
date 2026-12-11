package preflight

import (
	"errors"
	"reflect"
	"testing"
)

func TestProjectIssuerBindingUsesExactApprovedTenantAndPolicy(t *testing.T) {
	c, a := fixture(t)
	c.Issuers[0].Cognito.RequiredScopes[0], c.Issuers[0].Cognito.RequiredScopes[1] =
		c.Issuers[0].Cognito.RequiredScopes[1], c.Issuers[0].Cognito.RequiredScopes[0]
	b, err := ProjectIssuerBinding(c, a, issuer)
	if err != nil || b.Tenant != a.Issuers[0].Tenant || !reflect.DeepEqual(b.Cognito, a.Issuers[0].Cognito) {
		t.Fatalf("projection did not retain the exact approved tenant and policy: %v", err)
	}
	b.Cognito.RequiredScopes[0] = "changed/output"
	if a.Issuers[0].Cognito.RequiredScopes[0] != "chat/read" || c.Issuers[0].Cognito.RequiredScopes[0] != "chat/write" {
		t.Fatal("projection aliased caller-owned authorization policy")
	}
	c.Issuers[0].Tenant = tenantFor(t, "wrong-tenant")
	if b, err := ProjectIssuerBinding(c, a, issuer); b.Tenant.String() != "" || err != ErrIssuers {
		t.Fatal("wrong tenant gained auth configuration")
	}
}

func TestProjectIssuerBindingRejectsUnknownInactiveAndAliasedPools(t *testing.T) {
	const second = "https://cognito-idp.us-east-1.amazonaws.com/us-east-1_SyntheticB"
	const alias = "https://issuer-cognito-idp.us-east-1.amazonaws.com/us-east-1_SyntheticA"
	c, a := fixture(t)
	approvedOnly := a.Issuers[0]
	approvedOnly.Cognito.Issuer = second
	a.Issuers = append(a.Issuers, approvedOnly)
	noProjection := func(c Config, a Approval, name string) {
		t.Helper()
		got, err := ProjectIssuerBinding(c, a, name)
		if !errors.Is(err, ErrIssuers) || got.Tenant.String() != "" || got.Cognito.Issuer != "" {
			t.Fatal("invalid issuer returned a binding")
		}
	}
	noProjection(c, a, second)
	noProjection(c, a, alias)
	noProjection(c, a, "https://unknown.example.invalid")
	noProjection(c, a, "")
	duplicate := approvedOnly
	duplicate.Cognito.Issuer = alias
	duplicate.Tenant = tenantFor(t, "different-tenant")
	a.Issuers = append(a.Issuers, duplicate)
	noProjection(c, a, issuer)
}

func TestProjectIssuerBindingSelectsOwnTenantForSecondActiveIssuer(t *testing.T) {
	const secondIssuer = "https://cognito-idp.us-east-1.amazonaws.com/us-east-1_SyntheticB"
	c, a := fixture(t)
	second := a.Issuers[0]
	second.Tenant = tenantFor(t, "second-tenant")
	second.Cognito.Issuer = secondIssuer
	second.Cognito.ClientID = "second_client"
	second.Cognito.RequiredScopes = []string{"chat/read"}
	a.Issuers = append(a.Issuers, second)
	c.Issuers = append(c.Issuers, second)
	got, err := ProjectIssuerBinding(c, a, secondIssuer)
	if err != nil || got.Tenant != second.Tenant || got.Tenant == a.Issuers[0].Tenant ||
		!reflect.DeepEqual(got.Cognito, second.Cognito) {
		t.Fatalf("second active issuer did not resolve its own approved tenant and policy: %v", err)
	}
}

func TestProjectIssuerBindingRequiresFullListenerValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		port uint16
	}{
		{"missing", 0},
		{"mismatched", 8444},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, a := fixture(t)
			a.ListenerPort = tc.port
			got, err := ProjectIssuerBinding(c, a, issuer)
			if err != ErrListener || !reflect.DeepEqual(got, IssuerBinding{}) {
				t.Fatalf("invalid deployment listener yielded issuer config or wrong error: %v", err)
			}
		})
	}
}
