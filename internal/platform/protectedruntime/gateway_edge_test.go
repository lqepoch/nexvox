package protectedruntime

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

func TestGatewayHTTPSRequiresTheAuthenticatedReviewedEdge(t *testing.T) {
	root := &x509.Certificate{Raw: []byte("reviewed-edge-root")}
	leaf := &x509.Certificate{Raw: []byte("edge-leaf")}
	plan := preflight.GatewayIngress{
		Origin: "wss://chat.example.invalid", BrowserOrigins: []string{"https://client.example.invalid"},
		EdgePeers: []netip.Prefix{netip.MustParsePrefix("10.2.3.0/24")}, ClientCASHA256: sha256.Sum256(root.Raw),
	}
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	gate, err := gatewayHTTPS(plan, next)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		edit   func(*http.Request)
		accept bool
	}{
		{"native", func(r *http.Request) { r.Header.Del("Origin") }, true},
		{"approved browser", func(*http.Request) {}, true},
		{"foreign browser", func(r *http.Request) { r.Header.Set("Origin", "https://foreign.invalid") }, false},
		{"multiple origins", func(r *http.Request) { r.Header.Add("Origin", "https://client.example.invalid") }, false},
		{"spoofed proxy", func(r *http.Request) { r.Header.Set("Forwarded", "host=chat.example.invalid") }, false},
		{"wrong host", func(r *http.Request) { r.Host = "unapproved.invalid" }, false},
		{"outside private boundary", func(r *http.Request) { r.RemoteAddr = "10.3.3.4:34567" }, false},
		{"plain transport", func(r *http.Request) { r.TLS = nil }, false},
		{"no verified chain", func(r *http.Request) { r.TLS.VerifiedChains = nil }, false},
		{"wrong chain root", func(r *http.Request) {
			r.TLS.VerifiedChains = [][]*x509.Certificate{{leaf, &x509.Certificate{Raw: []byte("foreign-root")}}}
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, "https://chat.example.invalid/connection/websocket", nil)
			request.RemoteAddr = "10.2.3.4:34567"
			request.Header.Set("Origin", "https://client.example.invalid")
			request.TLS = &tls.ConnectionState{Version: tls.VersionTLS13, HandshakeComplete: true,
				PeerCertificates: []*x509.Certificate{leaf}, VerifiedChains: [][]*x509.Certificate{{leaf, root}}}
			tc.edit(request)
			response := httptest.NewRecorder()
			gate.ServeHTTP(response, request)
			if response.Code == http.StatusNoContent && tc.accept {
				return
			}
			if !tc.accept && response.Code == http.StatusForbidden && response.Header().Get("Cache-Control") == "private, no-store" {
				return
			}
			t.Fatalf("edge accept=%v status=%d", tc.accept, response.Code)
		})
	}
}
