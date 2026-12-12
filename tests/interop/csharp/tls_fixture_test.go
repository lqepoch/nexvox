//go:build linux

package csharp_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type probeTLSFiles struct{ root, otherRoot, cert, key string }

func makeProbeTLSFiles(t *testing.T, dir string) probeTLSFiles {
	t.Helper()
	newKey := func() *ecdsa.PrivateKey {
		t.Helper()
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal("generate test-only local TLS key")
		}
		return key
	}
	now := time.Now()
	newCA := func(name string, serial int64) (*x509.Certificate, *ecdsa.PrivateKey, []byte) {
		t.Helper()
		key := newKey()
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: name},
			NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
			BasicConstraintsValid: true, IsCA: true, MaxPathLenZero: true,
			KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
		if err != nil {
			t.Fatal("create test-only local CA")
		}
		parsed, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal("parse test-only local CA")
		}
		return parsed, key, der
	}
	parent, caKey, root := newCA("NexVox C# owned fixture root", 1)
	_, _, other := newCA("NexVox C# unrelated fixture root", 2)
	key := newKey()
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(3), Subject: pkix.Name{CommonName: "NexVox local fixture"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, parent, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal("create exact loopback TLS leaf")
	}
	pk, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal("marshal owner-only TLS key")
	}
	put := func(name, kind string, raw []byte) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: raw}), 0600); err != nil {
			t.Fatal("write owner-only TLS fixture material")
		}
		return path
	}
	return probeTLSFiles{
		root: put("owned-root.pem", "CERTIFICATE", root), otherRoot: put("unrelated-root.pem", "CERTIFICATE", other),
		cert: put("loopback.pem", "CERTIFICATE", der), key: put("loopback-private.pem", "PRIVATE KEY", pk),
	}
}
