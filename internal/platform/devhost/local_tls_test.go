//go:build linux || darwin

package devhost

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	sdk "github.com/centrifugal/centrifuge-go"
)

func TestActualNexVoxLocalTLS(t *testing.T) {
	fixture, bearer := writeFixture(t, true, true)
	cert, key, trust := newLocalTLSFixture(t, net.IPv4(127, 0, 0, 1))
	badCert, otherKey, otherTrust := newLocalTLSFixture(t, net.IPv4(127, 0, 0, 2))
	invalid := filepath.Join(t.TempDir(), "invalid.pem")
	if err := os.WriteFile(invalid, []byte("not PEM\n"), 0600); err != nil {
		t.Fatal("write invalid TLS test file")
	}
	exe := filepath.Join(t.TempDir(), "nexvox")
	build, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", exe, "../../../cmd/nexvox")
	out, err := cmd.CombinedOutput()
	cancel()
	if err != nil {
		t.Fatalf("build formal command: %v\n%s", err, out)
	}
	for _, c := range []struct {
		name string
		args []string
	}{
		{"missing_key", []string{"--tls-cert", cert}},
		{"missing_cert", []string{"--tls-key", key}},
		{"duplicate_cert", []string{"--tls-cert", cert, "--tls-cert", cert, "--tls-key", key}},
		{"invalid_pem", []string{"--tls-cert", invalid, "--tls-key", key}},
		{"mismatched_key", []string{"--tls-cert", cert, "--tls-key", otherKey}},
		{"wrong_literal_san", []string{"--tls-cert", badCert, "--tls-key", otherKey}},
	} {
		if !t.Run(c.name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
			defer stop()
			cmd := exec.CommandContext(ctx, exe, append([]string{"--mode", "local", "--fixture", fixture}, c.args...)...)
			cmd.Env = []string{logLevelEnv + "=Low"}
			var stdout bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, io.Discard
			if err := cmd.Run(); err == nil || ctx.Err() != nil || stdout.Len() != 0 {
				t.Fatal("invalid TLS config must exit promptly without readiness")
			}
		}) {
			t.FailNow()
		}
	}

	cycle := func(name string, verifyNegatives bool, flavors ...func(string, sdk.Config) *sdk.Client) netip.AddrPort {
		t.Helper()
		endpoint, stop := startFormalLocalTLS(t, exe, fixture, cert, key)
		defer stop()
		ctx, end := context.WithTimeout(t.Context(), 10*time.Second)
		defer end()
		origin := "https://" + endpoint.String()
		socket := "wss://" + endpoint.String() + socketPath
		tlsFor := func(roots *x509.CertPool) *tls.Config {
			return &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13, NextProtos: []string{"http/1.1"}}
		}
		newSDK := func(ctor func(string, sdk.Config) *sdk.Client, cfg *tls.Config) *sdk.Client {
			var attempted atomic.Bool
			return ctor(socket, sdk.Config{Token: bearer, TLSConfig: cfg,
				ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second, HandshakeTimeout: 2 * time.Second,
				Proxy: func(*http.Request) (*url.URL, error) { return nil, nil },
				NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					if network != "tcp" || addr != endpoint.String() || !attempted.CompareAndSwap(false, true) {
						return nil, errors.New("unexpected local TLS SDK dial")
					}
					return (&net.Dialer{}).DialContext(ctx, "tcp4", endpoint.String())
				}})
		}
		if verifyNegatives {
			untrusted := newSDK(sdk.NewProtobufClient, tlsFor(otherTrust))
			defer untrusted.Close()
			rejected := make(chan error, 1)
			untrusted.OnError(func(e sdk.ErrorEvent) { offerSDKResult(rejected, e.Error) })
			untrusted.OnConnected(func(sdk.ConnectedEvent) { offerSDKResult(rejected, nil) })
			sdkErr := untrusted.Connect()
			if sdkErr == nil {
				sdkErr = awaitSDKResult(t, ctx, rejected, "SDK rejected the untrusted endpoint")
			}
			untrusted.Close()
			if sdkErr == nil {
				t.Fatal("SDK established an untrusted WSS connection")
			}

			// The pinned SDK formats, rather than wraps, Gorilla's dial error.
			// Verify the typed cause with stock TLS and the same endpoint/trust.
			// 锁定版 SDK 格式化拨号错误而不包装；用相同端点和信任设置的原生 TLS 核验具体错误类型。
			conn, err := (&tls.Dialer{Config: tlsFor(otherTrust)}).DialContext(ctx, "tcp4", endpoint.String())
			if conn != nil {
				conn.Close()
			}
			var verification *tls.CertificateVerificationError
			var authority x509.UnknownAuthorityError
			if !errors.As(err, &verification) || !errors.As(err, &authority) {
				t.Fatal("native TLS did not report typed wrong-trust rejection")
			}

			wrong := tlsFor(trust)
			wrong.ServerName = "wrong-loopback.invalid"
			conn, err = (&tls.Dialer{Config: wrong}).DialContext(ctx, "tcp4", endpoint.String())
			if conn != nil {
				conn.Close()
			}
			var hostname x509.HostnameError
			if !errors.As(err, &hostname) {
				t.Fatal("same CA with wrong certificate identity was not rejected")
			}
			oldTLS := &tls.Config{RootCAs: trust, MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12}
			conn, err = (&tls.Dialer{Config: oldTLS}).DialContext(ctx, "tcp4", endpoint.String())
			if conn != nil {
				conn.Close()
			}
			if err == nil {
				t.Fatal("formal TLS listener accepted TLS 1.2")
			}
			plain := &http.Client{Transport: &http.Transport{}, Timeout: 2 * time.Second,
				CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
			defer plain.CloseIdleConnections()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+endpoint.String()+"/readyz", nil)
			if err != nil {
				t.Fatal("create owned plaintext probe")
			}
			resp, err := plain.Do(req)
			if err == nil {
				defer resp.Body.Close()
				if resp.StatusCode < 400 {
					t.Fatal("TLS listener admitted plaintext")
				}
			}
		}
		inboxes := make([]<-chan sdk.PublicationEvent, 0, len(flavors))
		for _, ctor := range flavors {
			peer := newSDK(ctor, tlsFor(trust))
			defer peer.Close()
			connect := make(chan bool, 1)
			peer.OnConnected(func(sdk.ConnectedEvent) { offerSDKResult(connect, true) })
			peer.OnError(func(sdk.ErrorEvent) { offerSDKResult(connect, false) })
			if err := peer.Connect(); err != nil || !awaitSDKResult(t, ctx, connect, "owned WSS SDK connect") {
				t.Fatal("trusted WSS SDK failed to connect")
			}
			inboxes = append(inboxes, acceptedSDKSubscribe(t, ctx, peer, topic))
			// Fence native subscribe before trusted HTTPS publication.
			// 在可信 HTTPS 发布前，确认原生订阅已处理。
			_, err := peer.Publish(ctx, topic, []byte(`{}`))
			requireSDKPermissionDenied(t, err)
		}
		client := &http.Client{Transport: &http.Transport{TLSClientConfig: tlsFor(trust)}, Timeout: 2 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		defer client.CloseIdleConnections()
		body := "formal HTTPS/WSS " + name
		payload, err := json.Marshal(map[string]string{"body": body})
		if err != nil {
			t.Fatal("encode owned HTTPS body")
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+restPath, bytes.NewReader(payload))
		if err != nil {
			t.Fatal("create owned HTTPS request")
		}
		req.Header.Set("Authorization", "Bearer "+bearer)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "tls-"+name)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal("owned HTTPS request failed")
		}
		defer resp.Body.Close()
		var receipt postReply
		if resp.StatusCode != http.StatusAccepted || resp.TLS == nil || resp.TLS.Version != tls.VersionTLS13 ||
			resp.TLS.NegotiatedProtocol != "http/1.1" || len(resp.TLS.VerifiedChains) == 0 ||
			json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&receipt) != nil || receipt.ID == "" {
			t.Fatal("missing verified TLS 1.3/HTTP1.1 and authorized HTTPS acceptance")
		}
		for _, inbox := range inboxes {
			event := awaitSDKResult(t, ctx, inbox, "matching WSS publication")
			var got publication
			if json.Unmarshal(event.Data, &got) != nil || got.ID != receipt.ID || got.Body != body {
				t.Fatal("WSS publication did not match owned HTTPS receipt")
			}
		}
		return endpoint
	}
	first := cycle("initial", true, sdk.NewJsonClient, sdk.NewProtobufClient)
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp4", first.String())
	stop()
	if conn != nil {
		conn.Close()
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatal("retired TLS listener not proved closed")
	}
	cycle("restart", false, sdk.NewJsonClient)
}

func startFormalLocalTLS(t *testing.T, exe, fixture, cert, key string) (netip.AddrPort, func()) {
	t.Helper()
	addr, _, stop := startFormalLocalTLSOwned(t, exe, fixture, cert, key)
	return addr, stop
}

func startFormalLocalTLSOwned(t *testing.T, exe, fixture, cert, key string) (netip.AddrPort, int, func()) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), exe, "--mode", "local", "--fixture", fixture,
		"--bind", "127.0.0.1:0", "--tls-cert", cert, "--tls-key", key)
	cmd.Env = []string{logLevelEnv + "=Low"}
	stdout := &stdoutCapture{ready: make(chan string, 1)}
	cmd.Stdout, cmd.Stderr = stdout, io.Discard
	if cmd.Start() != nil {
		t.Fatal("start owned TLS formal executable")
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	stopped := false
	stop := func() {
		t.Helper()
		if stopped {
			return
		}
		stopped = true
		if cmd.Process.Signal(os.Interrupt) != nil {
			t.Error("signal owned TLS formal executable")
		}
		select {
		case err := <-exited:
			if err != nil || strings.Count(stdout.String(), "\n") != 1 {
				t.Error("TLS executable did not stop cleanly with a single readiness line")
			}
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
			<-exited
			t.Error("TLS executable did not stop within budget")
		}
	}
	t.Cleanup(stop)
	select {
	case announcement := <-stdout.ready:
		raw, hasHTTPS := strings.CutPrefix(announcement, "https://")
		addr, err := netip.ParseAddrPort(raw)
		if !hasHTTPS || err != nil || addr.Addr() != netip.MustParseAddr("127.0.0.1") ||
			addr.Port() == 0 || addr.String() != raw {
			stop()
			t.Fatal("formal TLS command did not announce its literal HTTPS endpoint")
		}
		return addr, cmd.Process.Pid, stop
	case <-exited:
		stopped = true
		t.Fatal("formal TLS command did not start")
	case <-time.After(5 * time.Second):
		stop()
		t.Fatal("formal TLS readiness timeout")
	}
	return netip.AddrPort{}, 0, stop
}

func newLocalTLSFixture(t *testing.T, ip net.IP) (string, string, *x509.CertPool) {
	t.Helper()
	cert, key, roots, _ := newLocalTLSFixtureWithCA(t, ip)
	return cert, key, roots
}

func newLocalTLSFixtureWithCA(t *testing.T, ip net.IP) (string, string, *x509.CertPool, string) {
	t.Helper()
	newKey := func() *ecdsa.PrivateKey {
		t.Helper()
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal("generate ephemeral fixture TLS key")
		}
		return key
	}
	caKey, leafKey := newKey(), newKey()
	now := time.Now()
	caTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "NexVox ephemeral local root"}, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caBytes, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal("create ephemeral fixture trust root")
	}
	root, err := x509.ParseCertificate(caBytes)
	if err != nil {
		t.Fatal("parse ephemeral fixture trust root")
	}
	leafTemplate := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "NexVox ephemeral local leaf"}, NotBefore: caTemplate.NotBefore, NotAfter: caTemplate.NotAfter,
		IPAddresses: []net.IP{ip}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	leaf, err := x509.CreateCertificate(rand.Reader, leafTemplate, root, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal("create exact literal fixture certificate")
	}
	priv, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		t.Fatal("encode ephemeral leaf key")
	}
	area := t.TempDir()
	cert, key, rootPath := filepath.Join(area, "leaf.pem"), filepath.Join(area, "leaf-key.pem"), filepath.Join(area, "root.pem")
	if os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf}), 0600) != nil ||
		os.WriteFile(key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: priv}), 0600) != nil ||
		os.WriteFile(rootPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caBytes}), 0600) != nil {
		t.Fatal("write owner-only TLS fixture")
	}
	roots := x509.NewCertPool()
	roots.AddCert(root)
	return cert, key, roots, rootPath
}
