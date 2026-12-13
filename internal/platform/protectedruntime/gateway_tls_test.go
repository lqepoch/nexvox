package protectedruntime

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

type edgeTestCA struct {
	cert *x509.Certificate
	key  ed25519.PrivateKey
}

func newEdgeTestCA(t *testing.T, now time.Time, name string) edgeTestCA {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name}, NotBefore: now.Add(-time.Minute),
		NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageCertSign, BasicConstraintsValid: true, IsCA: true}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return edgeTestCA{cert, key}
}

func edgeTestLeaf(t *testing.T, now time.Time, ca edgeTestCA, dns string, use x509.ExtKeyUsage) tls.Certificate {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(2), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{use}}
	if dns != "" {
		template.DNSNames = []string{dns}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, pub, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func TestGatewayTLSAuthenticatesAnActualPrivateHop(t *testing.T) {
	now := time.Now()
	serverCA, edgeCA, foreignCA := newEdgeTestCA(t, now, "server"), newEdgeTestCA(t, now, "edge"), newEdgeTestCA(t, now, "foreign")
	serverName := "gateway.example.invalid"
	server := edgeTestLeaf(t, now, serverCA, serverName, x509.ExtKeyUsageServerAuth)
	edge := edgeTestLeaf(t, now, edgeCA, "", x509.ExtKeyUsageClientAuth)
	foreign := edgeTestLeaf(t, now, foreignCA, "", x509.ExtKeyUsageClientAuth)
	ingress := preflight.GatewayIngress{
		Origin: "wss://" + serverName, LeafSHA256: sha256.Sum256(server.Certificate[0]), ClientCASHA256: sha256.Sum256(edgeCA.cert.Raw),
	}
	if tcfg, err := gatewayTLS(ingress, server, foreignCA.cert.Raw, now); err == nil || tcfg != nil {
		t.Fatal("incorrect client CA satisfied the signed policy")
	}
	tcfg, err := gatewayTLS(ingress, server, edgeCA.cert.Raw, now)
	if err != nil {
		t.Fatal(err)
	}
	h := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !verifiedEdgeRoot(r.TLS, ingress.ClientCASHA256) {
			t.Error("handler was reached without the pinned verified CA")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	h.Config.ErrorLog = nil
	h.TLS = tcfg
	h.StartTLS()
	defer h.Close()
	roots := x509.NewCertPool()
	roots.AddCert(serverCA.cert)
	for _, tc := range []struct {
		name         string
		sni          string
		certificates []tls.Certificate
		want         bool
	}{
		{"mutual TLS", serverName, []tls.Certificate{edge}, true},
		{"missing edge identity", serverName, nil, false},
		{"foreign edge CA", serverName, []tls.Certificate{foreign}, false},
		{"wrong SNI", "wrong.example.invalid", []tls.Certificate{edge}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: tc.sni, Certificates: tc.certificates}}
			defer transport.CloseIdleConnections()
			resp, err := (&http.Client{Transport: transport, Timeout: 2 * time.Second}).Get(h.URL)
			if resp != nil {
				_ = resp.Body.Close()
			}
			if tc.want && (err != nil || resp == nil || resp.StatusCode != http.StatusNoContent) {
				t.Fatalf("valid mTLS hop did not work: %v", err)
			}
			if !tc.want && (err == nil || resp != nil) {
				t.Fatal("unapproved edge reached the gateway")
			}
		})
	}
}
