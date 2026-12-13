//go:build linux && amd64

package valkey_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/platform/standalone"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
	"golang.org/x/net/dns/dnsmessage"
)

const ownedDNSChild = "NEXVOX_EXACT_OWNED_VALKEY_DNS_CHILD"
const ownedTLSName = "broker.nexvox.test"

func TestOwnedTLSPrimaryDNSFollowsReplacement(t *testing.T) {
	runOwnedPrimaryDNSCase(t, false)
}

func TestOwnedTLSPrimaryDNSFollowsPromotedReplica(t *testing.T) {
	runOwnedPrimaryDNSCase(t, true)
}

func runOwnedPrimaryDNSCase(t *testing.T, replicated bool) {
	t.Helper()
	if os.Getenv("NEXVOX_VALKEY_TLS_CLUSTER_SERVER") == "" {
		t.Skip("owned Valkey binary required")
	}
	if os.Getenv(ownedDNSChild) != "1" {
		binary, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		test := "TestOwnedTLSPrimaryDNSFollowsReplacement"
		if replicated {
			test = "TestOwnedTLSPrimaryDNSFollowsPromotedReplica"
		}
		cmd := exec.CommandContext(ctx, binary, "-test.run=^"+test+"$", "-test.v", "-test.count=1")
		cmd.Env = []string{ownedDNSChild + "=1", "NEXVOX_VALKEY_TLS_CLUSTER_SERVER=" + os.Getenv("NEXVOX_VALKEY_TLS_CLUSTER_SERVER"), "TMPDIR=" + t.TempDir()}
		out, err := cmd.CombinedOutput()
		t.Logf("isolated child: %s", out)
		if err != nil {
			t.Fatal(err)
		}
		return
	}
	proveTLSPrimaryDNSFollowsReplacement(t, replicated)
}

func proveTLSPrimaryDNSFollowsReplacement(t *testing.T, replicated bool) {
	t.Helper()
	dir := t.TempDir()
	binary := clusterLocalBinary(t, dir)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	ca := issueClusterCert(t, dir, 1, nil)
	cert := issueClusterCert(t, dir, 2, &ca, ownedTLSName)
	client := issueClusterCert(t, dir, 3, &ca)
	pair, err := tls.LoadX509KeyPair(client.certPath, client.keyPath)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	tlsConfig := &tls.Config{ServerName: ownedTLSName, MinVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{pair}}
	reserved, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reserved.Addr().String()
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	if err := reserved.Close(); err != nil {
		t.Fatal(err)
	}
	secondAddress := net.JoinHostPort("127.0.0.2", port)
	dnsFlip, freshDNS := installOwnedValkeyDNS(t)
	f := &clusterLocalFixture{ctx: ctx, tls: tlsConfig, nodes: []clusterLocalPeer{{addr: address, cert: cert.cert}, {addr: secondAddress, cert: cert.cert}}}
	startBroker := func(index int, ip string) func() {
		t.Helper()
		directory := t.TempDir()
		config := fmt.Sprintf("bind %s\nprotected-mode yes\nport 0\ntls-port %s\ntls-protocols \"TLSv1.3\"\ntls-cert-file %q\ntls-key-file %q\ntls-ca-cert-file %q\ntls-auth-clients yes\ncluster-enabled no\nsave \"\"\nappendonly no\ndaemonize no\n", ip, port, cert.certPath, cert.keyPath, ca.certPath)
		if replicated {
			config += "tls-replication yes" + "\n"
			if index == 1 {
				config += "replicaof 127.0.0.1 " + port + "\n"
			}
		}
		path := filepath.Join(directory, "fixture.conf")
		if err := os.WriteFile(path, []byte(config), 0600); err != nil {
			t.Fatal(err)
		}
		process := exec.CommandContext(ctx, binary, path)
		process.Dir = directory
		process.Env = []string{"HOME=" + directory, "TMPDIR=" + directory}
		process.Stdout, process.Stderr = io.Discard, io.Discard
		if err := process.Start(); err != nil {
			t.Fatal(err)
		}
		exited := make(chan struct{})
		go func() { _ = process.Wait(); close(exited) }()
		var once sync.Once
		stop := func() { once.Do(func() { _ = process.Process.Kill(); <-exited }) }
		t.Cleanup(stop)
		waitCluster(t, ctx, func() bool {
			select {
			case <-exited:
				t.Fatal("owned TLS broker did not start")
			default:
			}
			got, err := f.call(index, "PING")
			return err == nil && got == "PONG"
		})
		return stop
	}
	stop := startBroker(0, "127.0.0.1")
	const replicatedKey = "nexvox-probe-replicated"
	const replicatedValue = "owned-pre-promotion-state"
	if replicated {
		startBroker(1, "127.0.0.2")
		if f.must(t, 0, "SET", replicatedKey, replicatedValue) != "OK" {
			t.Fatal("could not write the exact owned replication witness")
		}
		waitCluster(t, ctx, func() bool {
			replication, stateErr := f.call(1, "INFO", "replication")
			value, readErr := f.call(1, "GET", replicatedKey)
			return stateErr == nil && readErr == nil && value == replicatedValue &&
				strings.Contains(replication, "role:slave") && strings.Contains(replication, "master_link_status:up")
		})
	}
	const ns = "stable-tls-probe"
	startApp := func() *standalone.Server {
		t.Helper()
		local, closeApp := context.WithCancel(ctx)
		host, err := standalone.Start(local, standalone.Config{ListenAddress: "127.0.0.1:0", DrainTimeout: 2 * time.Second}, adapter.Config{
			AttachBroker: adapter.WithValkey(valkey.Config{Mode: valkey.Standalone, Endpoints: []string{net.JoinHostPort(ownedTLSName, port)}, Namespace: ns, TLS: tlsConfig, ConnectTimeout: 500 * time.Millisecond, IOTimeout: 500 * time.Millisecond}),
			Authenticate: func(_ context.Context, token string) (adapter.Subject, error) {
				if token != "tenant-a" {
					return adapter.Subject{}, errors.New("unknown fixture token")
				}
				return adapter.Subject{TenantID: token, UserID: "owned-stable-user", ExpiresAt: time.Now().Add(time.Minute)}, nil
			},
			AuthorizeSubscribe: func(_ context.Context, s adapter.Subject, key channel.WorldChannelKey) error {
				if s.TenantID != key.Tenant().String() {
					return errors.New("foreign fixture route")
				}
				return nil
			},
		})
		if err != nil {
			closeApp()
			t.Fatal(err)
		}
		t.Cleanup(func() {
			closeApp()
			if err := host.Wait(); err != nil {
				t.Error(err)
			}
		})
		return host
	}
	publish, subscribe := startApp(), startApp()
	key := clusterTestRoute(t, "tenant-a", "stable-tls-live")
	topic, err := adapter.WorldTopic(key)
	if err != nil {
		t.Fatal(err)
	}
	old := connectClusterPeer(t, ctx, subscribe, "tenant-a")
	old.subscribe(t, topic, true)
	marker := func(name string) []byte {
		t.Helper()
		body := []byte(fmt.Sprintf(`{"marker":%q}`, name))
		if err := publish.Publish(ctx, key, body); err != nil {
			t.Fatal(err)
		}
		return body
	}
	old.expect(t, topic, marker("before"))
	stop()
	begin := time.Now()
	if publish.Publish(ctx, key, []byte(`{"marker":"offline"}`)) == nil {
		t.Fatal("claimed publish success during broker outage")
	}
	if replicated {
		if f.must(t, 1, "REPLICAOF", "NO", "ONE") != "OK" {
			t.Fatal("the owned replica rejected explicit promotion")
		}
		info := f.must(t, 1, "INFO", "replication")
		if !strings.Contains(info, "role:master") || f.must(t, 1, "GET", replicatedKey) != replicatedValue {
			t.Fatal("explicit promotion did not preserve the witnessed replicated state")
		}
	} else {
		startBroker(1, "127.0.0.2")
	}
	dnsFlip.Store(true)
	wire := ns + ".client." + topic
	waitCluster(t, ctx, func() bool {
		r, err := f.call(1, "PUBSUB", "NUMSUB", wire)
		name, count, ok := strings.Cut(r, "\n")
		n, nerr := strconv.Atoi(count)
		return err == nil && ok && name == wire && nerr == nil && n > 0 && freshDNS.Load() > 0
	})
	old.expect(t, topic, marker("after"))
	at := time.Since(begin)
	fresh := connectClusterPeer(t, ctx, subscribe, "tenant-a")
	fresh.subscribe(t, topic, true)
	body := marker("shared")
	old.expect(t, topic, body)
	fresh.expect(t, topic, body)
	for _, peer := range []*clusterAppPeer{old, fresh} {
		if peer.decoder != nil {
			if _, err := peer.decoder.Decode(); !errors.Is(err, io.EOF) {
				t.Fatal("owned subscription had an extra reply in the publication frame")
			}
		}
		if err := peer.conn.SetReadDeadline(time.Now().Add(150 * time.Millisecond)); err != nil {
			t.Fatal("could not bound the terminal duplicate observation", err)
		}
		_, _, err := peer.conn.ReadMessage()
		var timeout net.Error
		if !errors.As(err, &timeout) || !timeout.Timeout() {
			t.Fatal("owned subscription produced an extra frame or disconnected during the terminal window")
		}
	}
	if replicated {
		t.Log("Exact pre-existing TLS replication state survived explicit promotion before the named endpoint moved")
	}
	t.Logf("stock adapter performed %d fresh DNS lookups after address switch; existing and fresh native sockets delivered, elapsed from confirmed primary stop to first retained delivery %v", freshDNS.Load(), at)
}

func installOwnedValkeyDNS(t *testing.T) (*atomic.Bool, *atomic.Int32) {
	t.Helper()
	local, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	old := net.DefaultResolver
	var switched atomic.Bool
	var queries atomic.Int32
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
		if !strings.HasPrefix(network, "udp") {
			return nil, errors.New("fixture only owns UDP DNS")
		}
		return (&net.Dialer{}).DialContext(ctx, "udp4", local.LocalAddr().String())
	}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		packet := make([]byte, 512)
		for {
			n, from, err := local.ReadFrom(packet)
			if err != nil {
				return
			}
			var req dnsmessage.Message
			if req.Unpack(packet[:n]) != nil || len(req.Questions) != 1 {
				continue
			}
			q := req.Questions[0]
			resp := dnsmessage.Message{Header: dnsmessage.Header{ID: req.ID, Response: true, RecursionAvailable: true}, Questions: req.Questions}
			if q.Name.String() != ownedTLSName+"." {
				resp.RCode = dnsmessage.RCodeNameError
			} else if q.Type == dnsmessage.TypeA {
				ip := [4]byte{127, 0, 0, 1}
				if switched.Load() {
					ip[3] = 2
					queries.Add(1)
				}
				resp.Answers = []dnsmessage.Resource{{Header: dnsmessage.ResourceHeader{Name: q.Name, Type: q.Type, Class: dnsmessage.ClassINET, TTL: 0}, Body: &dnsmessage.AResource{A: ip}}}
			}
			if wire, err := resp.Pack(); err == nil {
				_, _ = local.WriteTo(wire, from)
			}
		}
	}()
	t.Cleanup(func() { _ = local.Close(); <-done; net.DefaultResolver = old })
	return &switched, &queries
}
