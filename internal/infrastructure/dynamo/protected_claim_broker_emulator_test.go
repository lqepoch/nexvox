package dynamo

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

type ownedBrokerLaunch struct {
	profile                *valkey.ProtectedLoopback
	endpoint, ca, password string
	stop, start            func()
}

func ownedProtectedClaimBroker(t *testing.T, ctx context.Context, binary string) *valkey.ProtectedLoopback {
	t.Helper()
	return launchOwnedProtectedClaimBroker(t, ctx, binary).profile
}

func launchOwnedProtectedClaimBroker(t *testing.T, ctx context.Context, binary string) ownedBrokerLaunch {
	t.Helper()
	info, err := os.Lstat(binary)
	if err != nil || !filepath.IsAbs(binary) || !info.Mode().IsRegular() {
		t.Fatal("expected a regular absolute pinned Valkey test binary")
	}
	dir := t.TempDir()
	cert, trust := ownedProtectedTLS(t)
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]})
	certFile, keyFile := filepath.Join(dir, "tls.pem"), filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certFile, ca, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0600); err != nil {
		t.Fatal(err)
	}
	reserve, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reserve.Addr().String()
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		_ = reserve.Close()
		t.Fatal(err)
	}
	if err := reserve.Close(); err != nil {
		t.Fatal(err)
	}
	password := rand.Text()
	config := fmt.Sprintf("bind 127.0.0.1\nprotected-mode yes\nport 0\ntls-port %s\ntls-protocols %q\ntls-cert-file %q\ntls-key-file %q\ntls-auth-clients no\nrequirepass %q\nappendonly no\nsave %q\ndir %q\n", port, "TLSv1.3", certFile, keyFile, password, "", dir)
	conf := filepath.Join(dir, "valkey.conf")
	if err := os.WriteFile(conf, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	launch := func() func() {
		t.Helper()
		cmd := exec.CommandContext(ctx, binary, conf)
		cmd.Dir, cmd.Env = dir, []string{"HOME=" + dir, "TMPDIR=" + dir}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		started, done := make(chan struct{}, 1), make(chan struct{})
		go func() {
			defer close(done)
			scan := bufio.NewScanner(stdout)
			for scan.Scan() {
				if strings.Contains(scan.Text(), "Ready to accept connections") {
					select {
					case started <- struct{}{}:
					default:
					}
				}
			}
			_ = cmd.Wait()
		}()
		var stopOnce sync.Once
		stopCurrent := func() { stopOnce.Do(func() { _ = cmd.Process.Kill(); <-done }) }
		t.Cleanup(stopCurrent)
		select {
		case <-started:
		case <-done:
			t.Fatal("owned TLS broker exited before readiness")
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return stopCurrent
	}
	stop := launch()
	stopBroker := func() { stop() }
	startBroker := func() { stop = launch() }

	broker, err := valkey.NewProtectedLoopback(valkey.Config{
		Mode: valkey.Standalone, Endpoints: []string{address}, Namespace: "protected-world-claim-witness",
		TLS:            &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: trust},
		ConnectTimeout: 500 * time.Millisecond, IOTimeout: 500 * time.Millisecond,
		AuthCredentials: func(upstream.RedisAuthCredentialsContext) (upstream.RedisAuthCredentials, error) {
			return upstream.RedisAuthCredentials{Username: "default", Password: password}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return ownedBrokerLaunch{profile: broker, endpoint: address, ca: string(ca), password: password, stop: stopBroker, start: startBroker}
}
