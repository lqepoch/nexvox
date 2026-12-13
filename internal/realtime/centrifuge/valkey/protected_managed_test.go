package valkey

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

func TestManagedGatewayOnlySignsForApprovedTLSNetworks(t *testing.T) {
	tenant, _ := channel.ParseTenantID("fixture-tenant")
	dep := preflight.Deployment{Profile: preflight.Standalone, Region: "us-east-1"}
	binding := preflight.IssuerBinding{Tenant: tenant, Cognito: cognito.Config{
		Issuer: "https://cognito-idp.us-east-1.amazonaws.com/us-east-1_Fixture", ClientID: "fixture",
		Audience: "https://chat.example.invalid", RequiredScopes: []string{"chat/read"}, MaxKeyAge: time.Minute,
	}}
	budgets := preflight.Timeouts{ReadHeader: time.Second, ReadRequest: 2 * time.Second, Write: 2 * time.Second, Idle: 4 * time.Second, Authority: time.Second, Drain: 5 * time.Second}
	cfg := preflight.Config{
		Deployment: dep, ListenAddress: "10.0.0.2:8443", TLS: preflight.CustomerEdgeTLS,
		PublicWSSOrigin: "wss://chat.example.invalid", Timeouts: budgets, Issuers: []preflight.IssuerBinding{binding},
	}
	review := preflight.Approval{
		Deployment: dep, TLS: cfg.TLS, PublicWSSOrigin: cfg.PublicWSSOrigin, Issuers: cfg.Issuers,
		ListenerPort: 8443, PrivateNetworks: []netip.Prefix{netip.MustParsePrefix("10.0.0.0/24")},
		Timeouts: preflight.TimeoutBounds{Min: budgets, Max: budgets},
	}
	target := preflight.GatewayBrokerTarget{
		Partition: "aws", Region: dep.Region, Account: "123456789012", Role: "GatewayRole",
		Primary: "master.fixture.abcdef.use1.cache.amazonaws.com:6379", ReplicationGroup: "fixture", User: "fixture-user",
		Namespace: "protected-world-fixture", Peers: []netip.Prefix{netip.MustParsePrefix("10.8.1.0/24")},
		Connect: time.Second, IO: time.Second, Presence: time.Minute, Token: time.Second,
	}
	approval, err := preflight.ApproveGatewayBrokerTarget(cfg, review, target, target)
	if err != nil {
		t.Fatal(err)
	}
	bad := target
	bad.Peers = []netip.Prefix{netip.MustParsePrefix("0.0.0.0/0")}
	if _, err := preflight.ApproveGatewayBrokerTarget(cfg, review, bad, bad); err == nil {
		t.Fatal("public peers were allowed")
	}
	bad = target
	bad.Primary = "replica.fixture.abcdef.use1.cache.amazonaws.com:6379"
	if _, err := preflight.ApproveGatewayBrokerTarget(cfg, review, bad, bad); err == nil {
		t.Fatal("non-primary endpoint was allowed")
	}
	target.Peers[0] = netip.MustParsePrefix("10.9.1.0/24")
	owner, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls, stale := 0, false
	p, err := NewProtectedManagedGateway(owner, approval, func(ctx context.Context) (centrifuge.RedisAuthCredentials, time.Time, error) {
		calls++
		if _, ok := ctx.Deadline(); !ok {
			t.Error("token mint was not time bounded")
		}
		refresh := time.Now().Add(time.Minute)
		if stale {
			refresh = time.Now().Add(-time.Second)
		}
		return centrifuge.RedisAuthCredentials{Username: "fixture-user", Password: "synthetic", RefreshAfter: refresh}, time.Now().Add(3 * time.Minute), nil
	})
	if err != nil || calls != 0 {
		t.Fatalf("guarded broker construction must not sign: %v", err)
	}
	if p.config.TLS.ServerName != "master.fixture.abcdef.use1.cache.amazonaws.com" ||
		p.config.TLS.InsecureSkipVerify || p.config.Mode != Standalone || p.config.ShardedPartitions != 0 {
		t.Fatal("approved standalone TLS identity was not preserved")
	}
	ip := func(addr string, port int) centrifuge.RedisAuthCredentialsContext {
		return centrifuge.RedisAuthCredentialsContext{Address: &net.TCPAddr{IP: net.ParseIP(addr), Port: port}}
	}
	for _, ctx := range []centrifuge.RedisAuthCredentialsContext{
		{}, ip("127.0.0.1", 6379), ip("10.9.1.4", 6379), ip("10.8.1.4", 6380), ip("198.51.100.2", 6379),
	} {
		if cred, err := p.config.AuthCredentials(ctx); err == nil || cred.Password != "" {
			t.Fatal("unapproved peer received credentials")
		}
	}
	if calls != 0 {
		t.Fatal("unapproved peers reached token mint")
	}
	if cred, err := p.config.AuthCredentials(ip("10.8.1.4", 6379)); err != nil || cred.RefreshAfter.IsZero() || calls != 1 {
		t.Fatalf("approved peer did not get a refresh schedule: %v", err)
	}
	stale = true
	if cred, err := p.config.AuthCredentials(ip("10.8.1.4", 6379)); err == nil || cred.Password != "" {
		t.Fatal("invalid refresh schedule exposed credentials")
	}
	cancel()
	if _, err := p.config.AuthCredentials(ip("10.8.1.4", 6379)); err == nil || calls != 2 {
		t.Fatal("canceled owner fetched credentials")
	}
}
