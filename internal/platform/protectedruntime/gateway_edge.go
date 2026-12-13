package protectedruntime

import (
	"crypto/sha256"
	"crypto/tls"
	"net/http"
	"net/netip"
	"net/url"
	"slices"

	"github.com/lqepoch/nexvox/internal/platform/preflight"
	"github.com/lqepoch/nexvox/internal/platform/transporthost"
)

// gatewayHTTPS validates the authenticated edge hop without assigning authority to forwarding headers.
// gatewayHTTPS 验证已认证的边缘连接，不将代理转发头作为权威来源。
func gatewayHTTPS(ingress preflight.GatewayIngress, next http.Handler) (http.Handler, error) {
	origin, err := url.Parse(ingress.Origin)
	if err != nil || origin.Scheme != "wss" || origin.Host == "" || len(ingress.EdgePeers) == 0 ||
		ingress.ClientCASHA256 == [32]byte{} || next == nil {
		return nil, ErrConfig
	}
	host := origin.Host
	explicitOrigins := slices.Clone(ingress.BrowserOrigins)
	peers := slices.Clone(ingress.EdgePeers)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, err := netip.ParseAddrPort(r.RemoteAddr)
		origins := r.Header.Values("Origin")
		originOK := len(origins) == 0 || (len(origins) == 1 && slices.Contains(explicitOrigins, origins[0]))
		if err != nil || !approvedEdgePeer(peer.Addr(), peers) || !verifiedEdgeRoot(r.TLS, ingress.ClientCASHA256) ||
			!transporthost.MatchesDirectAuthority(r, host) || !originOK {
			w.Header().Set("Cache-Control", "private, no-store")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	}), nil
}

func approvedEdgePeer(peer netip.Addr, allowed []netip.Prefix) bool {
	if !peer.Is4() || !peer.IsPrivate() || peer.Zone() != "" {
		return false
	}
	for _, network := range allowed {
		if network.Contains(peer) {
			return true
		}
	}
	return false
}

func verifiedEdgeRoot(state *tls.ConnectionState, expected [32]byte) bool {
	if state == nil || state.Version < tls.VersionTLS13 || !state.HandshakeComplete || len(state.PeerCertificates) == 0 {
		return false
	}
	for _, chain := range state.VerifiedChains {
		if len(chain) > 1 && chain[len(chain)-1] != nil && sha256.Sum256(chain[len(chain)-1].Raw) == expected {
			return true
		}
	}
	return false
}
