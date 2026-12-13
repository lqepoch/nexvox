package preflight

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"strings"
	"testing"
	"time"
)

func TestGatewayStartupProjectsOnlyAuthenticatedReceiverPlan(t *testing.T) {
	anchor, approval, key, _, now := deploymentFixture(t)
	p := receiverGatewayCandidate{
		Schema: reviewedGatewaySchema, Region: "us-east-1", Account: "123456789012", Role: "GatewayRole",
		Listen: netip.MustParseAddrPort("10.0.0.2:8443"), EdgePeers: []netip.Prefix{netip.MustParsePrefix("10.1.2.0/24")},
		Origin: "wss://chat.example.invalid", BrowserOrigins: []string{"https://chat.example.invalid"},
		LeafSHA256: strings.Repeat("a", 64), ClientCASHA256: strings.Repeat("b", 64),
		Tenant: "fixture-tenant", World: "fixture-world", Channel: "fixture-room",
		Issuer:   "https://cognito-idp.us-east-1.amazonaws.com/us-east-1_Synthetic",
		ClientID: "gateway-fixture", Audience: "https://chat.example.invalid", Scopes: []string{"chat/read"},
		AuthorityTable: "SyntheticAuthority", DirectoryTable: "SyntheticDirectory",
		BrokerPrimary: "master.fixture.abcdef.use1.cache.amazonaws.com:6379", BrokerGroup: "fixture", BrokerUser: "gateway",
		BrokerNamespace: "protected-world-fixture", BrokerPeers: []netip.Prefix{netip.MustParsePrefix("10.8.1.0/24")},
	}
	raw := marshalDeploymentFixture(t, p)
	read := func(signed detachedDeploymentApproval, candidate []byte, clock time.Time) (GatewayStartup, error) {
		hash := sha256.Sum256(candidate)
		signed.CandidateSHA256 = hex.EncodeToString(hash[:])
		body := marshalDeploymentFixture(t, signed)
		files := map[string]deploymentFile{
			trustRootPath: {marshalDeploymentFixture(t, anchor), 1, 1},
			"/candidate":  {candidate, 1, 2}, "/approval": {body, 1, 3},
			"/signature": {ed25519.Sign(key, append([]byte(approvalDomain), body...)), 1, 4},
		}
		return loadGatewayStartup(t.Context(), func(_ context.Context, path string, _ int, _ bool) (deploymentFile, error) {
			return files[path], nil
		}, "/candidate", "/approval", "/signature", func() time.Time { return clock })
	}
	approval.Subject = reviewedGatewaySchema
	plan, err := read(approval, raw, now)
	d, b, ingress, route, ok := plan.Value(now)
	dd, binding, dOK := d.Value()
	bb, bOK := b.Value()
	if err != nil || !ok || !dOK || !bOK || route.Tenant().String() != p.Tenant || route.World().String() != p.World ||
		dd.DirectoryTable != p.DirectoryTable || binding.Cognito.Issuer != p.Issuer || bb.Primary != p.BrokerPrimary ||
		ingress.Listen != p.Listen || ingress.EdgePeers[0] != p.EdgePeers[0] {
		t.Fatalf("signed gateway scope was not projected: %v", err)
	}
	ingress.EdgePeers[0] = netip.MustParsePrefix("10.9.0.0/24")
	if _, _, next, _, _ := plan.Value(now); next.EdgePeers[0] != p.EdgePeers[0] {
		t.Fatal("gateway exposed mutable ingress scope")
	}
	if _, _, _, _, ok := plan.Value(time.Unix(approval.Expires, 0)); ok {
		t.Fatal("expired startup plan released capabilities")
	}
	wrongSubject := approval
	wrongSubject.Subject = "release-review"
	wrongProfile := approval
	wrongProfile.Profile = GameLift
	loopback := p
	loopback.Listen = netip.MustParseAddrPort("127.0.0.1:8443")
	badCA := p
	badCA.ClientCASHA256 = badCA.LeafSHA256
	longPin := p
	longPin.LeafSHA256 += strings.Repeat("a", 64)
	for _, tc := range []struct {
		name string
		sign detachedDeploymentApproval
		data []byte
	}{
		{"wrong subject", wrongSubject, raw},
		{"wrong profile", wrongProfile, raw},
		{"loopback", approval, marshalDeploymentFixture(t, loopback)},
		{"server leaf accepted as client CA", approval, marshalDeploymentFixture(t, badCA)},
		{"oversize fingerprint", approval, marshalDeploymentFixture(t, longPin)},
		{"unexpected write role", approval, append(bytes.Clone(raw[:len(raw)-1]), []byte(`,"messages_table":"other"}`)...)},
		{"duplicate schema", approval, append(bytes.Clone(raw[:len(raw)-1]), []byte(`,"schema":"receiver-gateway-v1"}`)...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, err := read(tc.sign, tc.data, now)
			if _, _, _, _, ok := q.Value(now); err == nil || ok {
				t.Fatal("unapproved candidate released startup capabilities")
			}
		})
	}
}
