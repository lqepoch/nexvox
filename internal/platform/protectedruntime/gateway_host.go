package protectedruntime

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"time"

	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/platform/preflight"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

type managedIngress struct {
	tls        *tls.Config
	policy     preflight.GatewayIngress
	broker     *valkey.ProtectedManagedGateway
	stillValid func() bool
}

// StartManaged starts a receive-only protected gateway behind an authenticated private TLS edge.
// It will not mount test or write routes and owns listener cleanup on failures.
// StartManaged 在经认证的私有 TLS 边缘后启动只接收网关。
// 不挂载测试或写入路由，启动失败时清理监听器。
func StartManaged(ctx context.Context, listener net.Listener, cfg Config, plan preflight.GatewayStartup,
	edgeCA []byte, broker *valkey.ProtectedManagedGateway) (*Host, error) {
	if absentOwner(listener) {
		return nil, ErrConfig
	}
	_, cache, ingress, route, ok := plan.Value(time.Now())
	addr, validAddr := literalTCPAddress(listener.Addr())
	if !ok || !validAddr || addr != ingress.Listen || !managedReceiverConfig(cfg, route) ||
		broker == nil || !broker.Matches(cache) {
		_ = listener.Close()
		return nil, ErrConfig
	}
	serverTLS, err := gatewayTLS(ingress, cfg.Certificate, edgeCA, time.Now())
	if err != nil {
		_ = listener.Close()
		return nil, err
	}
	cfg.Exchange = ingress.Timeouts.Authority
	cfg.ReadHeader = ingress.Timeouts.ReadHeader
	cfg.ReadRequest = ingress.Timeouts.ReadRequest
	cfg.Write = ingress.Timeouts.Write
	cfg.Idle = ingress.Timeouts.Idle
	cfg.Drain = ingress.Timeouts.Drain
	return start(ctx, listener, cfg, &managedIngress{tls: serverTLS, policy: ingress, broker: broker, stillValid: func() bool {
		_, _, _, _, current := plan.Value(time.Now())
		return current
	}})
}

func managedReceiverConfig(cfg Config, route channel.WorldChannelKey) bool {
	w := cfg.WorldAudience
	return w != nil && w.Route == route && cfg.Session.Tenant == route.Tenant() &&
		w.Broker == nil && absentOwner(w.Dispatch) && w.Stream == nil && w.LeasedStream == nil && cfg.WorldSend == nil &&
		cfg.PrivateTest == nil && cfg.PrivateInbox == nil && cfg.TimedEvents == nil && cfg.GroupTest == nil && cfg.DirectTLSName == "" && cfg.AdvertisedHTTPSPort == 0
}

func literalTCPAddress(raw net.Addr) (netip.AddrPort, bool) {
	tcp, ok := raw.(*net.TCPAddr)
	if !ok || tcp == nil {
		return netip.AddrPort{}, false
	}
	addr := tcp.AddrPort()
	return addr, addr.IsValid() && addr.Port() != 0 && addr.Addr().Zone() == ""
}

func gatewayTLS(ingress preflight.GatewayIngress, cert tls.Certificate, authorityDER []byte, now time.Time) (*tls.Config, error) {
	origin, err := url.Parse(ingress.Origin)
	if err != nil || origin.Hostname() == "" || !validCertificate(origin.Hostname(), cert, now) ||
		sha256.Sum256(cert.Certificate[0]) != ingress.LeafSHA256 || len(authorityDER) == 0 || len(authorityDER) > 64*1024 ||
		sha256.Sum256(authorityDER) != ingress.ClientCASHA256 {
		return nil, ErrConfig
	}
	ca, err := x509.ParseCertificate(authorityDER)
	if err != nil || !ca.IsCA || now.Before(ca.NotBefore) || !now.Before(ca.NotAfter) {
		return nil, ErrConfig
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	name := origin.Hostname()
	return &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{detachedServerCertificate(cert)}, SessionTicketsDisabled: true,
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool,
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			if hello.ServerName != name {
				return nil, ErrConfig
			}
			return nil, nil
		},
	}, nil
}

func awaitGatewayAudience(ctx context.Context, audience *worldruntime.AudienceOwner, route channel.WorldChannelKey, budget time.Duration) error {
	wait, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for wait.Err() == nil {
		if audience.Revision(route) != 0 {
			return nil
		}
		select {
		case <-wait.Done():
		case <-audience.Done():
			return ErrConfig
		case <-tick.C:
		}
	}
	return ErrConfig
}

func gatewayOriginPolicy(origins []string) func(*http.Request) bool {
	originSet := make(map[string]bool, len(origins))
	for _, origin := range origins {
		originSet[origin] = true
	}
	return func(r *http.Request) bool {
		values := r.Header.Values("Origin")
		return len(values) == 0 || len(values) == 1 && originSet[values[0]]
	}
}
