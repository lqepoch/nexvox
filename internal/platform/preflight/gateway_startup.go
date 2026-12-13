package preflight

import (
	"context"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
	"net/netip"
	"slices"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
)

const reviewedGatewaySchema = "receiver-gateway-v1"

type receiverGatewayCandidate struct {
	Schema          string         `json:"schema"`
	Region          string         `json:"region"`
	Account         string         `json:"account"`
	Role            string         `json:"role"`
	Listen          netip.AddrPort `json:"listen"`
	EdgePeers       []netip.Prefix `json:"edge_peers"`
	Origin          string         `json:"wss_origin"`
	BrowserOrigins  []string       `json:"browser_origins"`
	LeafSHA256      string         `json:"leaf_sha256"`
	ClientCASHA256  string         `json:"client_ca_sha256"`
	Tenant          string         `json:"tenant"`
	World           string         `json:"world"`
	Channel         string         `json:"channel"`
	Issuer          string         `json:"issuer"`
	ClientID        string         `json:"client_id"`
	Audience        string         `json:"audience"`
	Scopes          []string       `json:"scopes"`
	AuthorityTable  string         `json:"authority_table"`
	DirectoryTable  string         `json:"directory_table"`
	BrokerPrimary   string         `json:"broker_primary"`
	BrokerGroup     string         `json:"broker_group"`
	BrokerUser      string         `json:"broker_user"`
	BrokerNamespace string         `json:"broker_namespace"`
	BrokerPeers     []netip.Prefix `json:"broker_peers"`
}

// GatewayIngress contains the exact, reviewed listener and edge policy, not TLS private keys.
// GatewayIngress 保存确切的已批准监听和边缘策略，不包含 TLS 私钥。
type GatewayIngress struct {
	Listen                     netip.AddrPort
	Origin                     string
	BrowserOrigins             []string
	EdgePeers                  []netip.Prefix
	LeafSHA256, ClientCASHA256 [32]byte
	Timeouts                   Timeouts
}

// GatewayStartup contains receiver-only scope projected from one authenticated startup snapshot.
// GatewayStartup 保存由单份已验证启动快照投影出的只读接入作用域。
type GatewayStartup struct {
	storage         ApprovedDynamoGatewayTarget
	broker          ApprovedGatewayBrokerTarget
	ingress         GatewayIngress
	route           channel.WorldChannelKey
	issued, expires time.Time
}

// Value returns detached values only while the signed startup window is open.
// Value 仅在签名启动时限内返回相互独立的值。
func (g GatewayStartup) Value(now time.Time) (ApprovedDynamoGatewayTarget, ApprovedGatewayBrokerTarget, GatewayIngress, channel.WorldChannelKey, bool) {
	if now.IsZero() || now.Before(g.issued) || !now.Before(g.expires) || !g.route.Valid() {
		return ApprovedDynamoGatewayTarget{}, ApprovedGatewayBrokerTarget{}, GatewayIngress{}, channel.WorldChannelKey{}, false
	}
	ingress := g.ingress
	ingress.EdgePeers = slices.Clone(ingress.EdgePeers)
	ingress.BrowserOrigins = slices.Clone(ingress.BrowserOrigins)
	return g.storage, g.broker, ingress, g.route, true
}

// LoadGatewayStartup verifies and decodes one signed snapshot using the system trust root, without calling providers.
// LoadGatewayStartup 使用系统信任根核验并解析单份签名快照，不调用提供方。
func LoadGatewayStartup(ctx context.Context, candidate, approval, signature string) (GatewayStartup, error) {
	return loadGatewayStartup(ctx, systemDeploymentReader, candidate, approval, signature, time.Now)
}

func loadGatewayStartup(ctx context.Context, read deploymentReader, candidate, approval, signature string, clock func() time.Time) (GatewayStartup, error) {
	review, ok := readReviewedDeployment(ctx, read, candidate, approval, signature, clock)
	if !ok || review.scope.Profile != Standalone || review.scope.Subject != reviewedGatewaySchema {
		return GatewayStartup{}, ErrDeploymentVerification
	}
	var wire receiverGatewayCandidate
	if err := jsonv2.Unmarshal(review.candidate, &wire, jsonv2.RejectUnknownMembers(true)); err != nil || wire.Schema != reviewedGatewaySchema {
		return GatewayStartup{}, ErrDeploymentVerification
	}
	plan, err := projectGatewayStartup(wire, time.Unix(review.scope.Issued, 0), time.Unix(review.scope.Expires, 0))
	if err != nil || ctx.Err() != nil || !clock().Before(plan.expires) {
		return GatewayStartup{}, ErrDeploymentVerification
	}
	return plan, nil
}

func projectGatewayStartup(w receiverGatewayCandidate, issued, expiry time.Time) (GatewayStartup, error) {
	tenant, te := channel.ParseTenantID(w.Tenant)
	world, we := channel.ParseWorldID(w.World)
	room, ce := channel.ParseChannelID(w.Channel)
	route, re := channel.NewWorldChannelKey(tenant, world, room)
	leaf, leafOK := gatewayFingerprint(w.LeafSHA256)
	ca, caOK := gatewayFingerprint(w.ClientCASHA256)
	if te != nil || we != nil || ce != nil || re != nil || !leafOK || !caOK || leaf == ca || !gatewayPrivatePeers(w.EdgePeers) {
		return GatewayStartup{}, ErrDeploymentVerification
	}
	deployment := Deployment{Profile: Standalone, Region: w.Region}
	limits := Timeouts{ReadHeader: time.Second, ReadRequest: 3 * time.Second, Write: 4 * time.Second,
		Idle: 10 * time.Second, Authority: time.Second, Drain: 5 * time.Second}
	bindings := []IssuerBinding{{Tenant: tenant, Cognito: cognito.Config{
		Issuer: w.Issuer, ClientID: w.ClientID, Audience: w.Audience, RequiredScopes: w.Scopes, MaxKeyAge: 2 * time.Minute,
	}}}
	cfg := Config{Deployment: deployment, ListenAddress: w.Listen.String(), TLS: CustomerEdgeTLS,
		PublicWSSOrigin: w.Origin, BrowserOrigins: w.BrowserOrigins, Issuers: bindings, Timeouts: limits}
	// Constraints originate from the same independently signed startup snapshot, not process flags.
	// 约束来自同一份独立签名的启动快照，不来自进程参数。
	approval := Approval{Deployment: deployment, PrivateNetworks: []netip.Prefix{netip.PrefixFrom(w.Listen.Addr(), w.Listen.Addr().BitLen())},
		ListenerPort: w.Listen.Port(), TLS: CustomerEdgeTLS, PublicWSSOrigin: w.Origin,
		BrowserOrigins: w.BrowserOrigins, Issuers: bindings, Timeouts: TimeoutBounds{Min: limits, Max: limits}}
	storage := DynamoGatewayTarget{
		Partition: "aws", Region: w.Region, Account: w.Account, Role: w.Role, AuthorityTable: w.AuthorityTable,
		DirectoryTable: w.DirectoryTable, Tenant: tenant, Issuer: w.Issuer, Timeout: limits.Authority,
	}
	if w.Listen.Addr().IsLoopback() || !w.Listen.IsValid() {
		return GatewayStartup{}, ErrDeploymentVerification
	}
	d, err := ApproveDynamoGatewayTarget(cfg, approval, storage, storage)
	if err != nil {
		return GatewayStartup{}, err
	}
	cache := GatewayBrokerTarget{Partition: "aws", Region: w.Region, Account: w.Account, Role: w.Role, Primary: w.BrokerPrimary,
		ReplicationGroup: w.BrokerGroup, User: w.BrokerUser, Namespace: w.BrokerNamespace, Peers: w.BrokerPeers,
		Connect: 2 * time.Second, IO: 2 * time.Second, Presence: time.Minute, Token: time.Second}
	b, err := ApproveGatewayBrokerTarget(cfg, approval, cache, cache)
	if err != nil {
		return GatewayStartup{}, err
	}
	return GatewayStartup{storage: d, broker: b, route: route, issued: issued, expires: expiry,
		ingress: GatewayIngress{Listen: w.Listen, Origin: w.Origin, BrowserOrigins: slices.Clone(w.BrowserOrigins),
			EdgePeers: slices.Clone(w.EdgePeers), LeafSHA256: leaf, ClientCASHA256: ca, Timeouts: limits}}, nil
}

func gatewayFingerprint(raw string) ([32]byte, bool) {
	var hash [32]byte
	if len(raw) != 2*len(hash) {
		return hash, false
	}
	n, err := hex.Decode(hash[:], []byte(raw))
	return hash, err == nil && n == len(hash) && hash != [32]byte{} && hex.EncodeToString(hash[:]) == raw
}

func gatewayPrivatePeers(peers []netip.Prefix) bool {
	if len(peers) == 0 || len(peers) > 8 {
		return false
	}
	seen := make(map[netip.Prefix]bool)
	for _, p := range peers {
		inside := false
		for _, block := range privateNet {
			if p.IsValid() && p.Addr().Is4() && p == p.Masked() && p.Bits() >= max(16, block.Bits()) && block.Contains(p.Addr()) {
				inside = true
			}
		}
		if !inside || seen[p] {
			return false
		}
		seen[p] = true
	}
	return true
}
