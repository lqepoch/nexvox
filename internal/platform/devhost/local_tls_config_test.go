//go:build linux || darwin

package devhost

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func localTLSConfigFixture(t *testing.T, ip net.IP, usage x509.ExtKeyUsage, after time.Time) (string, string) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "owned local TLS test"},
		NotBefore: after.Add(-time.Hour), NotAfter: after,
		IPAddresses: []net.IP{ip}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage},
	}
	certDER, err := x509.CreateCertificate(rand.Reader, leaf, leaf, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cert, priv := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	if os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER}), 0400) != nil ||
		os.WriteFile(priv, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0600) != nil {
		t.Fatal("could not write owned local TLS material")
	}
	return cert, priv
}

func TestLocalTLSConfigExactOwnedLoopback(t *testing.T) {
	ip := netip.MustParseAddr("127.0.0.1")
	if cfg, err := loadLocalTLS("", "", netip.Addr{}); cfg != nil || err != nil {
		t.Fatal("not providing either path must leave TLS disabled")
	}
	cert, key := localTLSConfigFixture(t, net.IPv4(127, 0, 0, 1), x509.ExtKeyUsageServerAuth, time.Now().Add(time.Minute))
	cfg, err := loadLocalTLS(cert, key, ip)
	if err != nil || cfg == nil || cfg.MinVersion != tls.VersionTLS13 || cfg.MaxVersion != tls.VersionTLS13 ||
		len(cfg.NextProtos) != 1 || cfg.NextProtos[0] != "http/1.1" || len(cfg.Certificates) != 1 {
		t.Fatal("invalid exact local TLS configuration")
	}
	if cfg, err := loadLocalTLS(cert, key, netip.IPv6Loopback()); cfg != nil || err != errLocalTLS {
		t.Fatal("mismatching IP SAN did not fail closed")
	}
	clientCert, clientKey := localTLSConfigFixture(t, net.IPv4(127, 0, 0, 1), x509.ExtKeyUsageClientAuth, time.Now().Add(time.Minute))
	expiredCert, expiredKey := localTLSConfigFixture(t, net.IPv4(127, 0, 0, 1), x509.ExtKeyUsageServerAuth, time.Now().Add(-time.Minute))
	aliasedCert := filepath.Join(t.TempDir(), "alias.pem")
	if err := os.Link(cert, aliasedCert); err != nil {
		t.Fatal(err)
	}
	linkedKey := filepath.Join(t.TempDir(), "linked.pem")
	if err := os.Symlink(key, linkedKey); err != nil {
		t.Fatal(err)
	}
	oversized := filepath.Join(t.TempDir(), "oversized.key")
	if err := os.WriteFile(oversized, make([]byte, maxLocalKeyBytes+1), 0600); err != nil {
		t.Fatal(err)
	}
	for _, paths := range [][2]string{{cert, ""}, {"relative", key}, {clientCert, clientKey}, {cert, clientKey},
		{expiredCert, expiredKey}, {cert, aliasedCert}, {cert, linkedKey}, {cert, oversized}} {
		if cfg, err := loadLocalTLS(paths[0], paths[1], ip); cfg != nil || err != errLocalTLS {
			t.Fatal("unsafe TLS input or unusable certificate accepted")
		}
	}
	if err := os.Chmod(key, 0644); err != nil {
		t.Fatal(err)
	}
	if cfg, err := loadLocalTLS(cert, key, ip); cfg != nil || err != errLocalTLS {
		t.Fatal("non-private key was accepted")
	}
}
