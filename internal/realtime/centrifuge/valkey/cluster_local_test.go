//go:build linux && amd64

package valkey_test

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"

	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

// This fixture owns three TLS primaries and optionally one planned-handoff replica.
// 此夹具只管理三个 TLS 主节点及可选的计划交接副本。
const (
	clusterFixtureSize    = 3
	clusterFixtureSlots   = 16384
	clusterFixtureBinSHA  = "c05ac34e85d0c580a3b15d15f32f89544d8aa08a51efd757b3c3bccc63c5ab7e"
	clusterFixtureBinSize = 32 << 20
)

type clusterLocalPeer struct {
	addr, bus, id string
	replicaOf     string
	cert          *x509.Certificate
	min, max      int
}

type clusterLocalFixture struct {
	ctx   context.Context
	tls   *tls.Config
	nodes []clusterLocalPeer
}

// Supply only the server extracted from the project's checksum-pinned official
// Valkey 9.2.2 archive. Copy and verify before executing; no CLI or downloads.
// 只接受从项目固定校验和的官方包提取的服务器；复制校验后运行，不调用下载或外部 CLI。
func clusterLocalBinary(t *testing.T, dir string) string {
	t.Helper()
	path := os.Getenv("NEXVOX_VALKEY_TLS_CLUSTER_SERVER")
	if path == "" {
		t.Skip("provide the pinned official Valkey 9.2.2 server for the owned TLS cluster fixture")
	}
	info, err := os.Lstat(path)
	if !filepath.IsAbs(path) || err != nil || !info.Mode().IsRegular() || info.Size() > clusterFixtureBinSize {
		t.Fatal("expected an absolute regular pinned fixture binary")
	}
	in, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	opened, err := in.Stat()
	if err != nil || !os.SameFile(info, opened) {
		t.Fatal("fixture binary changed while opening")
	}
	out, err := os.OpenFile(filepath.Join(dir, "valkey-server"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0700)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.New()
	n, cpErr := io.Copy(io.MultiWriter(out, hash), io.LimitReader(in, clusterFixtureBinSize+1))
	if err := out.Close(); err != nil || cpErr != nil || n > clusterFixtureBinSize || hex.EncodeToString(hash.Sum(nil)) != clusterFixtureBinSHA {
		t.Fatal("Valkey binary does not match the pinned official archive member")
	}
	return out.Name()
}

type clusterCertificate struct {
	cert              *x509.Certificate
	key               *ecdsa.PrivateKey
	certPath, keyPath string
}

func issueClusterCert(t *testing.T, dir string, serial int64, issuer *clusterCertificate, names ...string) clusterCertificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: fmt.Sprintf("local fixture %d", serial)}, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature,
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	template.DNSNames = names
	parent, signer := template, key
	if issuer == nil {
		template.IsCA = true
		template.KeyUsage = x509.KeyUsageCertSign
		template.ExtKeyUsage = nil
		template.IPAddresses = nil
	} else {
		parent, signer = issuer.cert, issuer.key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, parent, &key.PublicKey, signer)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	priv, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	result := clusterCertificate{cert, key, filepath.Join(dir, fmt.Sprintf("cert-%d.pem", serial)), filepath.Join(dir, fmt.Sprintf("key-%d.pem", serial))}
	if err := os.WriteFile(result.certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(result.keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: priv}), 0600); err != nil {
		t.Fatal(err)
	}
	return result
}

func newClusterLocalFixture(t *testing.T, withReplica bool) *clusterLocalFixture {
	t.Helper()
	dir := t.TempDir()
	binary := clusterLocalBinary(t, dir)
	budget, size := 18*time.Second, clusterFixtureSize
	if withReplica {
		budget, size = 24*time.Second, clusterFixtureSize+1
	}
	ctx, cancel := context.WithTimeout(t.Context(), budget)
	t.Cleanup(cancel)
	ca := issueClusterCert(t, dir, 1, nil)
	client := issueClusterCert(t, dir, 2, &ca)
	clientPair, err := tls.LoadX509KeyPair(client.certPath, client.keyPath)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	f := &clusterLocalFixture{ctx: ctx, nodes: make([]clusterLocalPeer, size), tls: &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{clientPair}}}
	held := make([]net.Listener, size*2)
	for i := range held {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		held[i] = l
		t.Cleanup(func() { _ = l.Close() })
	}
	for i := range f.nodes {
		nodeDir := filepath.Join(dir, "node-"+strconv.Itoa(i))
		if err := os.Mkdir(nodeDir, 0700); err != nil {
			t.Fatal(err)
		}
		cert := issueClusterCert(t, dir, int64(i+3), &ca)
		addr, bus := held[2*i].Addr().String(), held[2*i+1].Addr().String()
		_, port, _ := net.SplitHostPort(addr)
		_, busPort, _ := net.SplitHostPort(bus)
		f.nodes[i] = clusterLocalPeer{addr: addr, bus: bus, cert: cert.cert, min: i * clusterFixtureSlots / clusterFixtureSize, max: (i+1)*clusterFixtureSlots/clusterFixtureSize - 1}
		if i >= clusterFixtureSize {
			f.nodes[i].min, f.nodes[i].max = -1, -1
		}
		replication := ""
		if withReplica {
			replication = "tls-replication yes\n"
		}
		cfg := fmt.Sprintf(`bind 127.0.0.1
protected-mode yes
port 0
tls-port %s
tls-cluster yes
%stls-auth-clients yes
tls-protocols "TLSv1.2 TLSv1.3"
tls-cert-file %q
tls-key-file %q
tls-ca-cert-file %q
cluster-enabled yes
cluster-port %s
cluster-announce-ip 127.0.0.1
cluster-announce-tls-port %s
cluster-announce-bus-port %s
cluster-config-file nodes.conf
cluster-node-timeout 3000
save ""
appendonly no
daemonize no
`, port, replication, cert.certPath, cert.keyPath, ca.certPath, busPort, port, busPort)
		configPath := filepath.Join(nodeDir, "fixture.conf")
		if err := os.WriteFile(configPath, []byte(cfg), 0600); err != nil {
			t.Fatal(err)
		}
		if err := held[2*i].Close(); err != nil {
			t.Fatal(err)
		}
		if err := held[2*i+1].Close(); err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, binary, configPath)
		cmd.Dir = nodeDir
		cmd.Env = []string{"PATH=/usr/bin:/bin", "HOME=" + nodeDir, "TMPDIR=" + nodeDir}
		cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		exited := make(chan struct{})
		go func() { _ = cmd.Wait(); close(exited) }()
		t.Cleanup(func() {
			_ = cmd.Process.Kill()
			select {
			case <-exited:
			case <-time.After(time.Second):
				t.Error("owned cluster child did not exit")
			}
		})
		waitCluster(t, ctx, func() bool {
			select {
			case <-exited:
				t.Fatal("owned Valkey node could not start TLS")
			default:
			}
			ok, err := f.call(i, "PING")
			return err == nil && ok == "PONG"
		})
	}
	for i := range f.nodes {
		n := &f.nodes[i]
		n.id = f.must(t, i, "CLUSTER", "MYID")
		if _, err := hex.DecodeString(n.id); err != nil || len(n.id) != 40 {
			t.Fatal("invalid cluster node ID")
		}
		if n.min >= 0 && f.must(t, i, "CLUSTER", "ADDSLOTSRANGE", strconv.Itoa(n.min), strconv.Itoa(n.max)) != "OK" {
			t.Fatal("failed exact slot assignment")
		}
		if i != 0 {
			_, port, _ := net.SplitHostPort(n.addr)
			_, bus, _ := net.SplitHostPort(n.bus)
			if f.must(t, 0, "CLUSTER", "MEET", "127.0.0.1", port, bus) != "OK" {
				t.Fatal("failed owned node join")
			}
		}
	}
	f.waitExact(t)
	return f
}

func (f *clusterLocalFixture) waitExact(t *testing.T) {
	t.Helper()
	waitCluster(t, f.ctx, func() bool {
		ready := true
		for i := range f.nodes {
			raw, err := f.call(i, "CLUSTER", "NODES")
			if err != nil {
				t.Fatal("could not read owned topology")
			}
			exact, err := f.exactTopology(i, raw)
			if err != nil {
				t.Fatal(err)
			}
			info, err := f.call(i, "CLUSTER", "INFO")
			if err != nil {
				t.Fatal("could not read owned slot state")
			}
			info = "\r\n" + info
			ready = ready && exact && strings.Contains(info, "\r\ncluster_state:ok\r\n") &&
				strings.Contains(info, "\r\ncluster_slots_assigned:16384\r\n") && strings.Contains(info, "\r\ncluster_size:3\r\n") && strings.Contains(info, fmt.Sprintf("\r\ncluster_known_nodes:%d\r\n", len(f.nodes)))
		}
		return ready
	})
}

func waitCluster(t *testing.T, ctx context.Context, fn func() bool) {
	t.Helper()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for !fn() {
		select {
		case <-ctx.Done():
			t.Fatal("owned cluster did not converge within fixture budget")
		case <-ticker.C:
		}
	}
}

func (f *clusterLocalFixture) call(i int, args ...string) (string, error) {
	return f.exchange(i, false, args)
}

func (f *clusterLocalFixture) exchange(i int, readonly bool, args []string) (string, error) {
	n := f.nodes[i]
	dial := tls.Dialer{NetDialer: &net.Dialer{Timeout: 200 * time.Millisecond}, Config: f.tls}
	conn, err := dial.DialContext(f.ctx, "tcp4", n.addr)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	certs := conn.(*tls.Conn).ConnectionState().PeerCertificates
	if len(certs) == 0 || !certs[0].Equal(n.cert) {
		return "", errors.New("wrong owned node certificate")
	}
	if err := conn.SetDeadline(time.Now().Add(500 * time.Millisecond)); err != nil {
		return "", err
	}
	reply := bufio.NewReader(io.LimitReader(conn, 16384))
	if readonly {
		if _, err := io.WriteString(conn, "*1\r\n$8\r\nREADONLY\r\n"); err != nil {
			return "", err
		}
		if got, err := fixtureRESP(reply, false); err != nil || got != "OK" {
			return "", errors.New("replica did not admit fixture READONLY")
		}
	}
	var cmd strings.Builder
	fmt.Fprintf(&cmd, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&cmd, "$%d\r\n%s\r\n", len(arg), arg)
	}
	if _, err := io.WriteString(conn, cmd.String()); err != nil {
		return "", err
	}
	return fixtureRESP(reply, true)
}

func fixtureRESP(reply *bufio.Reader, allowArray bool) (string, error) {
	raw, err := reply.ReadString('\n')
	if err != nil || len(raw) < 3 || !strings.HasSuffix(raw, "\r\n") {
		return "", errors.New("invalid bounded fixture reply")
	}
	value := raw[1 : len(raw)-2]
	switch raw[0] {
	case '+', ':':
		return value, nil
	case '$':
		n, err := strconv.Atoi(value)
		if err != nil || n < 0 || n > 16000 {
			return "", errors.New("fixture bulk length invalid")
		}
		data := make([]byte, n+2)
		if _, err := io.ReadFull(reply, data); err != nil || string(data[n:]) != "\r\n" {
			return "", errors.New("fixture bulk frame incomplete")
		}
		return string(data[:n]), nil
	case '*':
		if !allowArray || value != "2" {
			return "", errors.New("unexpected fixture array")
		}
		a, err := fixtureRESP(reply, false)
		if err != nil {
			return "", err
		}
		b, err := fixtureRESP(reply, false)
		if err != nil {
			return "", err
		}
		return a + "\n" + b, nil
	default:
		return "", errors.New("unexpected owned cluster response")
	}
}

func (f *clusterLocalFixture) must(t *testing.T, i int, args ...string) string {
	t.Helper()
	got, err := f.call(i, args...)
	if err != nil {
		t.Fatalf("owned cluster rejected %s", args[0])
	}
	return got
}

func (f *clusterLocalFixture) exactTopology(self int, raw string) (bool, error) {
	seen := map[string]bool{}
	complete := true
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 8 {
			return false, errors.New("invalid cluster node observation")
		}
		loc := strings.Split(fields[1], ",")
		if len(loc) > 2 || (len(loc) == 2 && loc[1] != "") {
			return false, errors.New("unexpected cluster hostname")
		}
		endpoint, owned := "", false
		var node clusterLocalPeer
		for _, allowed := range f.nodes {
			_, bus, _ := net.SplitHostPort(allowed.bus)
			if loc[0] == allowed.addr+"@"+bus {
				node, endpoint, owned = allowed, allowed.addr, true
				break
			}
		}
		if !owned || seen[endpoint] {
			return false, errors.New("unknown or duplicate cluster peer announcement")
		}
		seen[endpoint] = true
		role, parent, length := "master", "-", 8
		if node.replicaOf != "" {
			role, parent = "slave", node.replicaOf
		}
		if node.min >= 0 {
			length = 9
		}
		if fields[0] != node.id || len(fields) != length || fields[3] != parent || fields[7] != "connected" ||
			(node.min >= 0 && fields[8] != fmt.Sprintf("%d-%d", node.min, node.max)) {
			complete = false
			continue
		}
		if endpoint == f.nodes[self].addr {
			role = "myself," + role
		}
		if fields[2] != role {
			complete = false
		}
	}
	return complete && len(seen) == len(f.nodes), nil
}

func TestLocalValkeyTLSClusterOwnedTopology(t *testing.T) {
	f := newClusterLocalFixture(t, false)
	wrongCA := f.tls.Clone()
	wrongCA.RootCAs = x509.NewCertPool()
	noClient := f.tls.Clone()
	noClient.Certificates = nil
	for _, cfg := range []*tls.Config{wrongCA, noClient} {
		dial := tls.Dialer{NetDialer: &net.Dialer{Timeout: 300 * time.Millisecond}, Config: cfg}
		conn, err := dial.DialContext(f.ctx, "tcp4", f.nodes[0].addr)
		if err == nil {
			_ = conn.SetDeadline(time.Now().Add(300 * time.Millisecond))
			_, _ = io.WriteString(conn, "*1\r\n$4\r\nPING\r\n")
			buf := make([]byte, 1)
			if _, err = conn.Read(buf); err == nil {
				t.Error("unexpected TLS peer passed validation")
			}
			_ = conn.Close()
		}
	}
	conn, err := (&net.Dialer{Timeout: 300 * time.Millisecond}).DialContext(f.ctx, "tcp4", f.nodes[0].addr)
	if err != nil {
		t.Fatal("owned TLS socket was not reachable for plaintext refusal")
	}
	_ = conn.SetDeadline(time.Now().Add(300 * time.Millisecond))
	_, _ = io.WriteString(conn, "*1\r\n$4\r\nPING\r\n")
	one := make([]byte, 1)
	_, plainErr := conn.Read(one)
	_ = conn.Close()
	if plainErr == nil {
		t.Fatal("owned TLS port returned a plaintext protocol response")
	}
	if f.must(t, 0, "PING") != "PONG" {
		t.Fatal("valid TLS peer did not survive negative checks")
	}
	node, err := upstream.New(upstream.Config{})
	if err != nil {
		t.Fatal(err)
	}
	cfg := valkey.Config{Mode: valkey.Cluster, Endpoints: []string{f.nodes[0].addr}, ShardedPartitions: 8, Namespace: "tls-local", AllowInsecureLoopback: true}
	if release, err := valkey.Attach(node, cfg); release != nil || err == nil {
		t.Fatal("cluster accepted plaintext configuration")
	}
	t.Run("application_fanout", func(t *testing.T) { checkClusterFanout(t, f) })
}
