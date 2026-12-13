package valkey

import (
	"context"
	"crypto/tls"
	"net"
	"net/netip"
	"strconv"
	"time"

	"github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

// GatewayTokenSource returns sensitive short-lived signing output only to an approved broker attachment.
// GatewayTokenSource 仅向获准的中间件适配器交付敏感的短期签名结果。
type GatewayTokenSource func(context.Context) (username, secret string, refreshAfter, expiresAt time.Time, err error)

// ProtectedManagedGateway is the exclusive managed TLS broker attachment for a receiving gateway.
// ProtectedManagedGateway 是接收网关专用的托管 TLS 中间件连接。
type ProtectedManagedGateway struct {
	config   Config
	approval preflight.ApprovedGatewayBrokerTarget
}

// NewProtectedManagedGateway binds an approved peer policy without connecting or requesting a token.
// NewProtectedManagedGateway 绑定获准的对端策略，不连接或请求令牌。
func NewProtectedManagedGateway(owner context.Context, approval preflight.ApprovedGatewayBrokerTarget, issue GatewayTokenSource) (*ProtectedManagedGateway, error) {
	target, ok := approval.Value()
	if owner == nil || owner.Err() != nil || !ok || issue == nil {
		return nil, errInvalid
	}
	name, port, err := net.SplitHostPort(target.Primary)
	if err != nil {
		return nil, errInvalid
	}
	number, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		return nil, errInvalid
	}
	cfg := Config{
		Mode: Standalone, Endpoints: []string{target.Primary}, Namespace: target.Namespace,
		TLS:            &tls.Config{MinVersion: tls.VersionTLS12, ServerName: name},
		ConnectTimeout: target.Connect, IOTimeout: target.IO, PresenceTTL: target.Presence,
		AuthCredentials: func(call centrifuge.RedisAuthCredentialsContext) (centrifuge.RedisAuthCredentials, error) {
			ip, ok := call.Address.(*net.TCPAddr)
			if !ok || ip == nil || ip.Zone != "" || ip.Port != int(number) || owner.Err() != nil {
				return centrifuge.RedisAuthCredentials{}, errConnect
			}
			addr, ok := netip.AddrFromSlice(ip.IP)
			if !ok || !approvedGatewayPeer(addr.Unmap(), target.Peers) {
				return centrifuge.RedisAuthCredentials{}, errConnect
			}
			bounded, cancel := context.WithTimeout(owner, target.Token)
			defer cancel()
			username, secret, refreshAfter, expiry, err := issue(bounded)
			now := time.Now()
			if err != nil || bounded.Err() != nil || username != target.User || secret == "" ||
				!refreshAfter.After(now) || !refreshAfter.Before(expiry) || expiry.After(now.Add(15*time.Minute)) {
				return centrifuge.RedisAuthCredentials{}, errConnect
			}
			return centrifuge.RedisAuthCredentials{Username: username, Password: secret, RefreshAfter: refreshAfter}, nil
		},
	}
	if _, err := cfg.shardConfig(); err != nil {
		return nil, err
	}
	return &ProtectedManagedGateway{config: cfg, approval: approval}, nil
}

func approvedGatewayPeer(addr netip.Addr, peers []netip.Prefix) bool {
	for _, p := range peers {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// Matches binds the attachment to the exact independently approved startup target.
// Matches 将中间件适配器绑定到独立批准的确切启动目标。
func (p *ProtectedManagedGateway) Matches(approval preflight.ApprovedGatewayBrokerTarget) bool {
	return p != nil && p.approval.Matches(approval)
}

// Attach binds the reviewed broker without falling back to local or memory providers.
// Attach 连接已审阅的中间件，不回退到本地或进程内存提供方。
func (p *ProtectedManagedGateway) Attach(node *centrifuge.Node) (func(), error) {
	if p == nil || p.config.AuthCredentials == nil {
		return nil, errInvalid
	}
	return Attach(node, p.config)
}
