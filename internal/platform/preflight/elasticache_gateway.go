package preflight

import (
	"errors"
	"net"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// ErrGatewayBroker identifies a missing or mismatched approved gateway broker target.
// ErrGatewayBroker 表示网关中间件目标未经批准或与批准不符。
var ErrGatewayBroker = errors.New("unapproved gateway broker target")

var gatewayCacheID = regexp.MustCompile("^[a-z][a-z0-9-]{0,39}$")

// GatewayBrokerTarget pins one standalone TLS primary and its expected peer networks and IAM user.
// GatewayBrokerTarget 固定一个独立 TLS 主端点及其预期对端网段与 IAM 用户。
type GatewayBrokerTarget struct {
	Partition, Region, Account, Role string
	Primary, ReplicationGroup, User  string
	Namespace                        string
	Peers                            []netip.Prefix
	Connect, IO, Presence, Token     time.Duration
}

// ApprovedGatewayBrokerTarget seals a separately approved provider tuple.
// ApprovedGatewayBrokerTarget 封存单独批准的提供方参数。
type ApprovedGatewayBrokerTarget struct{ target GatewayBrokerTarget }

// Value returns owned copies of peer networks, never credential material.
// Value 返回对端网段的独立副本，不返回凭证。
func (a ApprovedGatewayBrokerTarget) Value() (GatewayBrokerTarget, bool) {
	t := a.target
	t.Peers = slices.Clone(t.Peers)
	return t, t.Primary != ""
}

// ApproveGatewayBrokerTarget checks exact input and does not resolve or contact the endpoint.
// ApproveGatewayBrokerTarget 核对确切输入，不解析或连接端点。
func ApproveGatewayBrokerTarget(c Config, a Approval, proposed, reviewed GatewayBrokerTarget) (ApprovedGatewayBrokerTarget, error) {
	if err := Validate(c, a); err != nil {
		return ApprovedGatewayBrokerTarget{}, err
	}
	if !sameGatewayBroker(proposed, reviewed) || !validDynamoWorkload(c, proposed.Partition, proposed.Region, proposed.Account, proposed.Role) ||
		!validPrimary(proposed.Primary) || !validCacheID(proposed.ReplicationGroup) || !validCacheID(proposed.User) ||
		!strings.HasPrefix(proposed.Namespace, "protected-world-") || len(proposed.Namespace) <= len("protected-world-") ||
		len(proposed.Namespace) > 48 || !hostLabel.MatchString(proposed.Namespace) ||
		len(proposed.Peers) == 0 || len(proposed.Peers) > 8 ||
		proposed.Connect < 10*time.Millisecond || proposed.Connect > 3*time.Second || proposed.IO < 10*time.Millisecond || proposed.IO > 5*time.Second ||
		proposed.Token <= 0 || proposed.Token > proposed.Connect || proposed.Token > 3*time.Second ||
		proposed.Presence < time.Minute || proposed.Presence > 5*time.Minute || proposed.Presence%time.Second != 0 {
		return ApprovedGatewayBrokerTarget{}, ErrGatewayBroker
	}
	peers := slices.Clone(proposed.Peers)
	seen := make(map[netip.Prefix]bool)
	for _, p := range peers {
		inside := false
		for _, block := range privateNet {
			if p.IsValid() && p.Addr().Is4() && p == p.Masked() && p.Bits() >= max(16, block.Bits()) && block.Contains(p.Addr()) {
				inside = true
			}
		}
		if !inside || seen[p] {
			return ApprovedGatewayBrokerTarget{}, ErrGatewayBroker
		}
		seen[p] = true
	}
	proposed.Peers = peers
	return ApprovedGatewayBrokerTarget{target: proposed}, nil
}

func sameGatewayBroker(p, r GatewayBrokerTarget) bool {
	return p.Partition == r.Partition && p.Region == r.Region && p.Account == r.Account && p.Role == r.Role &&
		p.Primary == r.Primary && p.ReplicationGroup == r.ReplicationGroup && p.User == r.User &&
		p.Namespace == r.Namespace && slices.Equal(p.Peers, r.Peers) && p.Connect == r.Connect && p.IO == r.IO &&
		p.Presence == r.Presence && p.Token == r.Token
}

func validCacheID(v string) bool {
	return gatewayCacheID.MatchString(v) && !strings.HasSuffix(v, "-") && !strings.Contains(v, "--")
}

func validPrimary(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || len(host) > 253 || !strings.HasPrefix(host, "master.") || !strings.HasSuffix(host, ".cache.amazonaws.com") {
		return false
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 || strconv.FormatUint(n, 10) != port {
		return false
	}
	labels := strings.Split(host, ".")
	if len(labels) != 7 {
		return false
	}
	for _, label := range labels {
		if len(label) > 63 || !hostLabel.MatchString(label) {
			return false
		}
	}
	return true
}
