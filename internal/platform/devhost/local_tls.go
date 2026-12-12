package devhost

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"time"
)

const (
	maxLocalCertBytes = 64 << 10
	maxLocalKeyBytes  = 16 << 10
)

var errLocalTLS = errors.New("invalid owner-only local TLS configuration")

// loadLocalTLS configures only the already-selected literal loopback IP.
// loadLocalTLS 仅配置已选择的字面环回 IP。
func loadLocalTLS(certPath, keyPath string, bound netip.Addr) (*tls.Config, error) {
	if certPath == "" && keyPath == "" {
		return nil, nil
	}
	if !filepath.IsAbs(certPath) || !filepath.IsAbs(keyPath) || filepath.Clean(certPath) == filepath.Clean(keyPath) ||
		(bound != netip.MustParseAddr("127.0.0.1") && bound != netip.IPv6Loopback()) {
		return nil, errLocalTLS
	}
	certPEM, certFile, err := readLocalTLSInput(certPath, maxLocalCertBytes)
	if err != nil {
		return nil, errLocalTLS
	}
	keyPEM, keyFile, err := readLocalTLSInput(keyPath, maxLocalKeyBytes)
	if err != nil || os.SameFile(certFile, keyFile) {
		return nil, errLocalTLS
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil || len(pair.Certificate) == 0 {
		return nil, errLocalTLS
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return nil, errLocalTLS
	}
	now := time.Now()
	if now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) || leaf.IsCA ||
		len(leaf.UnhandledCriticalExtensions) != 0 ||
		!slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageServerAuth) ||
		(leaf.KeyUsage != 0 && leaf.KeyUsage&x509.KeyUsageDigitalSignature == 0) ||
		leaf.VerifyHostname(bound.String()) != nil {
		return nil, errLocalTLS
	}
	pair.Leaf = leaf
	return &tls.Config{
		MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13,
		NextProtos: []string{"http/1.1"}, Certificates: []tls.Certificate{pair},
	}, nil
}

// readLocalTLSInput rechecks the same private regular descriptor before reading bounded bytes.
// readLocalTLSInput 重新核验同一个仅属主可读的常规文件描述符，然后有界读取。
func readLocalTLSInput(path string, max int64) ([]byte, os.FileInfo, error) {
	before, err := os.Lstat(path)
	if err != nil || !ownerOnly(before) || before.Size() <= 0 || before.Size() > max {
		return nil, nil, errLocalTLS
	}
	file, err := openFixture(path)
	if err != nil {
		return nil, nil, errLocalTLS
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !ownerOnly(info) || !os.SameFile(before, info) || info.Size() <= 0 || info.Size() > max {
		return nil, nil, errLocalTLS
	}
	raw, err := io.ReadAll(io.LimitReader(file, max+1))
	if err != nil || int64(len(raw)) != info.Size() || int64(len(raw)) > max {
		return nil, nil, errLocalTLS
	}
	return raw, info, nil
}
