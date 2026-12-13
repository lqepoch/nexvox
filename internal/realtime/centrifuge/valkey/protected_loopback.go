package valkey

import (
	"crypto/tls"
	"net"
	"net/netip"
	"slices"
	"strings"

	"github.com/centrifugal/centrifuge"
)

const protectedNamespace = "protected-world-"

// ProtectedLoopback owns the deliberately local-only protected broker attachment.
// ProtectedLoopback 管理明确限制在本地的受保护中间件连接。
type ProtectedLoopback struct {
	config Config
}

// NewProtectedLoopbackStatic binds operator-supplied local credentials without exporting an SDK callback to callers.
// NewProtectedLoopbackStatic 绑定运营方提供的本地凭证，不向调用方暴露 SDK 回调。
func NewProtectedLoopbackStatic(cfg Config, username, password string) (*ProtectedLoopback, error) {
	if cfg.AuthCredentials != nil || username == "" || password == "" {
		return nil, errInvalid
	}
	cfg.AuthCredentials = func(centrifuge.RedisAuthCredentialsContext) (centrifuge.RedisAuthCredentials, error) {
		return centrifuge.RedisAuthCredentials{Username: username, Password: password}, nil
	}
	return NewProtectedLoopback(cfg)
}

// NewProtectedLoopback requires exact loopback addressing, explicit trust, and protected-only scope.
// NewProtectedLoopback 要求确切回环地址、显式信任和独立受保护命名空间。
func NewProtectedLoopback(cfg Config) (*ProtectedLoopback, error) {
	if cfg.Mode != Standalone || len(cfg.Endpoints) != 1 || cfg.AllowInsecureLoopback ||
		cfg.TLS == nil || cfg.TLS.RootCAs == nil || cfg.TLS.MinVersion < tls.VersionTLS13 ||
		cfg.AuthCredentials == nil || !strings.HasPrefix(cfg.Namespace, protectedNamespace) || len(cfg.Namespace) <= len(protectedNamespace) {
		return nil, errInvalid
	}
	host, _, err := net.SplitHostPort(cfg.Endpoints[0])
	if err != nil {
		return nil, errInvalid
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || (ip != netip.MustParseAddr("127.0.0.1") && ip != netip.IPv6Loopback()) {
		return nil, errInvalid
	}
	exact, loopback, ok := parseEndpoint(cfg.Endpoints[0])
	if !ok || !loopback || exact != cfg.Endpoints[0] {
		return nil, errInvalid
	}
	cfg.Endpoints = slices.Clone(cfg.Endpoints)
	cfg.TLS = cfg.TLS.Clone()
	cfg.TLS.RootCAs = cfg.TLS.RootCAs.Clone()
	get := cfg.AuthCredentials
	cfg.AuthCredentials = func(c centrifuge.RedisAuthCredentialsContext) (centrifuge.RedisAuthCredentials, error) {
		if c.Address == nil || c.Address.String() != exact {
			return centrifuge.RedisAuthCredentials{}, errConnect
		}
		creds, err := get(c)
		if err != nil || creds.Username == "" || creds.Password == "" {
			return centrifuge.RedisAuthCredentials{}, errConnect
		}
		return creds, nil
	}
	if _, err := cfg.shardConfig(); err != nil {
		return nil, errInvalid
	}
	return &ProtectedLoopback{config: cfg}, nil
}

// Attach never falls back to an ordinary or in-memory broker.
// Attach 绝不回退到普通中间件或进程内存中间件。
func (p *ProtectedLoopback) Attach(node *centrifuge.Node) (func(), error) {
	if p == nil || len(p.config.Endpoints) != 1 {
		return nil, errInvalid
	}
	return Attach(node, p.config)
}
