package preflight

import (
	"errors"
	"math"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
)

const (
	origin    = "wss://chat.example.invalid"
	webOrigin = "https://game.example.invalid"
	issuer    = "https://cognito-idp.us-east-1.amazonaws.com/us-east-1_SyntheticA"
)

func tenantFor(t *testing.T, raw string) channel.TenantID {
	t.Helper()
	tenant, err := channel.ParseTenantID(raw)
	if err != nil {
		t.Fatal(err)
	}
	return tenant
}

func fixture(t *testing.T) (Config, Approval) {
	t.Helper()
	b := IssuerBinding{Tenant: tenantFor(t, "tenant-synthetic"),
		Cognito: cognito.Config{Issuer: issuer, ClientID: "synthetic_client",
			Audience: "https://api.example.invalid/game", RequiredScopes: []string{"chat/read", "chat/write"}, MaxKeyAge: 10 * time.Minute}}
	clone := b
	clone.Cognito.RequiredScopes = slices.Clone(b.Cognito.RequiredScopes)
	deployment := Deployment{Profile: Standalone, Region: "us-east-1"}
	return Config{
		Deployment: deployment, ListenAddress: "10.20.30.40:8443",
		TLS: CustomerEdgeTLS, PublicWSSOrigin: origin, BrowserOrigins: []string{webOrigin},
		Issuers:  []IssuerBinding{b},
		Timeouts: Timeouts{time.Second, 3 * time.Second, 4 * time.Second, 10 * time.Second, time.Second, 8 * time.Second},
	}, Approval{
		Deployment:      deployment,
		ListenerPort:    8443,
		PrivateNetworks: []netip.Prefix{netip.MustParsePrefix("10.20.0.0/16"), netip.MustParsePrefix("fd00:20::/48")},
		TLS:             CustomerEdgeTLS, PublicWSSOrigin: origin, BrowserOrigins: []string{webOrigin},
		Issuers: []IssuerBinding{clone},
		Timeouts: TimeoutBounds{
			Min: Timeouts{100 * time.Millisecond, time.Second, time.Second, 2 * time.Second, 100 * time.Millisecond, 2 * time.Second},
			Max: Timeouts{2 * time.Second, 5 * time.Second, 5 * time.Second, 30 * time.Second, 2 * time.Second, 15 * time.Second},
		},
	}
}

func TestExplicitApprovedProductionSubsets(t *testing.T) {
	t.Parallel()
	for _, topology := range []GameLiftTopology{"", ManagedEC2Adjunct, ManagedContainerSupport, IndependentFleet} {
		c, a := fixture(t)
		if topology != "" {
			c.Deployment.Profile = GameLift
			c.Deployment.GameLiftTopology = topology
			a.Deployment = c.Deployment
		}
		// A second separately trusted pool may serve the same tenant without merging issuers.
		// 独立可信的第二个用户池可服务同一租户，但不合并签发方。
		extra := c.Issuers[0]
		extra.Cognito.Issuer = "https://issuer-cognito-idp.us-west-2.amazonaws.com/us-west-2_Another"
		extra.Cognito.RequiredScopes = []string{"chat/write", "chat/read"}
		a.Issuers = append(a.Issuers, extra)
		c.Issuers = append(c.Issuers, extra)
		c.ListenAddress = "[fd00:20::12]:8443"
		c.BrowserOrigins = nil
		if err := Validate(c, a); err != nil {
			t.Fatalf("explicit approved %s/%s fixture failed: %v", c.Deployment.Profile, topology, err)
		}
	}
}

func TestRejectProfileRegionAndListenerAliases(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*Config, *Approval)
		want   error
	}{
		{"explicit dev fixture", func(c *Config, _ *Approval) { c.UseDevelopmentFixture = true }, ErrDevelopment},
		{"no implicit region", func(c *Config, a *Approval) { c.Deployment.Region = ""; a.Deployment = c.Deployment }, ErrDeployment},
		{"region mismatch", func(c *Config, _ *Approval) { c.Deployment.Region = "us-west-2" }, ErrDeployment},
		{"malformed region", func(c *Config, a *Approval) {
			c.Deployment.Region = "not_a_region"
			a.Deployment = c.Deployment
		}, ErrDeployment},
		{"unknown profile", func(c *Config, a *Approval) { c.Deployment.Profile = "combined"; a.Deployment = c.Deployment }, ErrDeployment},
		{"standalone cannot assume GameLift", func(c *Config, a *Approval) {
			c.Deployment.GameLiftTopology = ManagedEC2Adjunct
			a.Deployment = c.Deployment
		}, ErrDeployment},
		{"GameLift needs separate variant", func(c *Config, a *Approval) { c.Deployment.Profile = GameLift; a.Deployment = c.Deployment }, ErrDeployment},
		{"other GameLift approval not portable", func(c *Config, a *Approval) {
			c.Deployment.Profile, c.Deployment.GameLiftTopology = GameLift, ManagedEC2Adjunct
			a.Deployment.Profile, a.Deployment.GameLiftTopology = GameLift, ManagedContainerSupport
		}, ErrDeployment},
		{"no listener approval", func(_ *Config, a *Approval) { a.PrivateNetworks = nil }, ErrListener},
		{"public prefix masquerades as private", func(_ *Config, a *Approval) {
			a.PrivateNetworks = append(a.PrivateNetworks, netip.MustParsePrefix("10.0.0.0/7"))
		}, ErrListener},
		{"unmasked prefix", func(_ *Config, a *Approval) {
			a.PrivateNetworks = []netip.Prefix{netip.MustParsePrefix("10.20.30.40/16")}
		}, ErrListener},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, a := fixture(t)
			tc.change(&c, &a)
			if err := Validate(c, a); !errors.Is(err, tc.want) {
				t.Fatalf("preflight = %v; want %v", err, tc.want)
			}
		})
	}

	for _, listener := range []string{"", "0.0.0.0:8443", "[::]:8443", "127.0.0.1:8443", "[::1]:8443", "localhost:8443",
		"192.0.2.10:8443", "10.20.30.40:0", "10.40.1.2:8443", "[::ffff:10.20.30.40]:8443", "[fd00:20::1%eth0]:8443",
		"postgres://secret@10.20.30.40:8443"} {
		c, a := fixture(t)
		c.ListenAddress = listener
		if err := Validate(c, a); !errors.Is(err, ErrListener) || strings.Contains(err.Error(), "secret") {
			t.Fatalf("unsafe listener was accepted or exposed: %v", err)
		}
	}
}

func TestTLSOriginsAndIssuerPoliciesDoNotLeakValues(t *testing.T) {
	t.Parallel()
	const privateMarker = "secret-fragment"
	for _, raw := range []string{"ws://chat.example.invalid", "wss://*.example.invalid", "wss://localhost",
		"wss://local.localhost", "wss://127.0.0.1", "wss://[::1]", "wss://chat.example.invalid/",
		"wss://secret-fragment:password@chat.example.invalid", "wss://chat.example.invalid?secret-fragment",
		"wss://chat.example.invalid#secret-fragment", "wss://chat.example.invalid:443", "wss://chat.example.invalid:08443",
		"wss://chat.example.invalid.", "wss://chat.example.invalid:0"} {
		c, a := fixture(t)
		c.PublicWSSOrigin, a.PublicWSSOrigin = raw, raw
		if err := Validate(c, a); !errors.Is(err, ErrTLS) || strings.Contains(err.Error(), privateMarker) {
			t.Fatalf("unsafe WSS origin was accepted or exposed: %v", err)
		}
	}

	for _, test := range []struct {
		name   string
		change func(*Config, *Approval)
		want   error
	}{
		{"TLS strategy not proven", func(c *Config, a *Approval) { c.TLS = "pretend-direct"; a.TLS = c.TLS }, ErrTLS},
		{"unapproved public origin", func(c *Config, _ *Approval) { c.PublicWSSOrigin = "wss://another.example.invalid" }, ErrTLS},
		{"unsafe origin allowlist wildcard", func(c *Config, a *Approval) {
			c.BrowserOrigins, a.BrowserOrigins = []string{"https://*.example.invalid"}, []string{"https://*.example.invalid"}
		}, ErrOrigins},
		{"unapproved browser", func(c *Config, _ *Approval) { c.BrowserOrigins = []string{"https://unauthorized.example.invalid"} }, ErrOrigins},
		{"duplicate browser origins", func(c *Config, _ *Approval) { c.BrowserOrigins = append(c.BrowserOrigins, webOrigin) }, ErrOrigins},
		{"no approved issuers", func(_ *Config, a *Approval) { a.Issuers = nil }, ErrIssuers},
		{"missing issuer", func(c *Config, _ *Approval) { c.Issuers = nil }, ErrIssuers},
		{"issuer user info", func(c *Config, a *Approval) {
			c.Issuers[0].Cognito.Issuer = "https://secret-fragment@cognito-idp.us-east-1.amazonaws.com/us-east-1_SyntheticA"
			a.Issuers[0] = c.Issuers[0]
		}, ErrIssuers},
		{"non Cognito endpoint", func(c *Config, a *Approval) {
			c.Issuers[0].Cognito.Issuer = "https://synthetic.example.invalid/not-cognito"
			a.Issuers[0] = c.Issuers[0]
		}, ErrIssuers},
		{"tenant changed", func(c *Config, _ *Approval) { c.Issuers[0].Tenant = tenantFor(t, "other-tenant") }, ErrIssuers},
		{"client changed", func(c *Config, _ *Approval) { c.Issuers[0].Cognito.ClientID = "secret-fragment" }, ErrIssuers},
		{"audience URL authority", func(c *Config, a *Approval) {
			c.Issuers[0].Cognito.Audience = "https://secret-fragment:p@api.example.invalid"
			a.Issuers[0] = c.Issuers[0]
		}, ErrIssuers},
		{"audience changed", func(c *Config, _ *Approval) { c.Issuers[0].Cognito.Audience = "urn:other" }, ErrIssuers},
		{"duplicate scopes", func(c *Config, a *Approval) {
			c.Issuers[0].Cognito.RequiredScopes = []string{"chat/read", "chat/read"}
			a.Issuers[0] = c.Issuers[0]
		}, ErrIssuers},
		{"scope with separator", func(c *Config, a *Approval) {
			c.Issuers[0].Cognito.RequiredScopes = []string{"chat/read chat/write"}
			a.Issuers[0] = c.Issuers[0]
		}, ErrIssuers},
		{"scope omitted", func(c *Config, _ *Approval) { c.Issuers[0].Cognito.RequiredScopes = nil }, ErrIssuers},
		{"scope changed", func(c *Config, _ *Approval) { c.Issuers[0].Cognito.RequiredScopes = []string{"chat/read"} }, ErrIssuers},
		{"key lifetime changed", func(c *Config, _ *Approval) { c.Issuers[0].Cognito.MaxKeyAge = time.Second }, ErrIssuers},
		{"pool alias cannot create another tenant", func(c *Config, a *Approval) {
			alias := c.Issuers[0]
			alias.Tenant = tenantFor(t, "other-tenant")
			alias.Cognito.Issuer = strings.Replace(issuer, "://cognito", "://issuer-cognito", 1)
			c.Issuers, a.Issuers = append(c.Issuers, alias), append(a.Issuers, alias)
		}, ErrIssuers},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, a := fixture(t)
			test.change(&c, &a)
			err := Validate(c, a)
			if !errors.Is(err, test.want) || strings.Contains(err.Error(), privateMarker) {
				t.Fatalf("configuration accepted or error exposed proposed values: %v", err)
			}
		})
	}
}

func TestExplicitBudgetFloorsCeilingsAndRelations(t *testing.T) {
	t.Parallel()
	for _, change := range []func(*Config, *Approval){
		func(c *Config, _ *Approval) { c.Timeouts = Timeouts{} },
		func(c *Config, _ *Approval) { c.Timeouts.ReadHeader = time.Nanosecond },
		func(c *Config, _ *Approval) { c.Timeouts.Idle = time.Hour },
		func(c *Config, _ *Approval) {
			c.Timeouts.ReadRequest = time.Second
			c.Timeouts.ReadHeader = 2 * time.Second
		},
		func(c *Config, _ *Approval) { c.Timeouts.Write = time.Second; c.Timeouts.Authority = 2 * time.Second },
		func(_ *Config, a *Approval) { a.Timeouts.Min.Authority = 0 },
		func(_ *Config, a *Approval) { a.Timeouts.Max.Authority = time.Duration(math.MaxInt64) },
		func(_ *Config, a *Approval) { a.Timeouts.Max.Authority = time.Nanosecond },
	} {
		c, a := fixture(t)
		change(&c, &a)
		if err := Validate(c, a); !errors.Is(err, ErrTimeouts) {
			t.Fatalf("unsupported candidate budgets were accepted: %v", err)
		}
	}
	c, a := fixture(t)
	c.Timeouts = a.Timeouts.Min
	if err := Validate(c, a); err != nil {
		t.Fatalf("reviewed exact floor rejected: %v", err)
	}
	c.Timeouts = a.Timeouts.Max
	if err := Validate(c, a); err != nil {
		t.Fatalf("reviewed exact ceiling rejected: %v", err)
	}
}
