//go:build linux && amd64

package valkey_test

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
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

	"github.com/aws/aws-sdk-go-v2/aws"
	upstream "github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/infrastructure/awsconfig"
	"github.com/lqepoch/nexvox/internal/platform/standalone"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

func TestLocalValkeyTLSRotatesDedicatedSubscriptionCredentials(t *testing.T) {
	t.Run("acl-only", func(t *testing.T) { testLocalValkeyTLSRotates(t, false) })
	t.Run("sdk-presigned-token", func(t *testing.T) { testLocalValkeyTLSRotates(t, true) })
}

func testLocalValkeyTLSRotates(t *testing.T, presign bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f, tlsConfig, address := startOwnedStandaloneTLSValkey(t, ctx)
	const username, successor = "owned-rotate", "owned-renewed"
	var raw [48]byte
	rand.Read(raw[:])
	first, second := hex.EncodeToString(raw[:24]), hex.EncodeToString(raw[24:])
	if ack, err := f.call(0, "ACL", "SETUSER", username, "on", ">"+first, "~*", "&*", "+@all"); err != nil || ack != "OK" {
		t.Fatal("owned synthetic ACL setup failed")
	}
	signed := map[string]*awsconfig.ElastiCachePresigner{}
	if presign {
		for _, u := range []string{username, successor} {
			p, err := awsconfig.NewElastiCachePresigner(awsconfig.ElastiCacheScope{ReplicationGroup: "owned-cache", Region: "us-east-1", User: u},
				aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
					return aws.Credentials{AccessKeyID: "OWNEDSYNTHETICKEY", SecretAccessKey: first, SessionToken: "owned-acl-fixture", CanExpire: true, Expires: time.Now().Add(time.Minute)}, nil
				}), time.Second)
			if err != nil {
				t.Fatal("owned fixture presigner not admitted")
			}
			signed[u] = p
		}
	}
	tokenFor := func(user, password string) (string, error) {
		p := signed[user]
		if p == nil {
			return password, nil
		}
		token, err := p.Token(ctx)
		if err != nil || token.Username != user || !strings.HasPrefix(token.Password(), "owned-cache/?") || !token.ExpiresAt.After(time.Now()) {
			return "", errors.New("owned token is unavailable")
		}
		// Valkey's test ACL accepts the fixture token as a password; it does not implement IAM.
		// 测试 ACL 将夹具令牌作为密码接受；Valkey 此处不实现 IAM。
		ack, err := f.call(0, "ACL", "SETUSER", user, ">"+token.Password())
		if err != nil || ack != "OK" {
			return "", errors.New("owned token handoff was rejected")
		}
		return token.Password(), nil
	}
	var phase atomic.Bool
	var refreshes atomic.Int32
	next := time.Now().Add(2 * time.Second)
	credentials := func(c upstream.RedisAuthCredentialsContext) (upstream.RedisAuthCredentials, error) {
		if c.Address == nil || c.Address.String() != address {
			return upstream.RedisAuthCredentials{}, errors.New("unowned authentication destination")
		}
		if phase.Load() {
			refreshes.Add(1)
			password, err := tokenFor(successor, second)
			return upstream.RedisAuthCredentials{Username: successor, Password: password}, err
		}
		password, err := tokenFor(username, first)
		return upstream.RedisAuthCredentials{Username: username, Password: password, RefreshAfter: next}, err
	}
	const ns = "stable-tls-probe"
	startApp := func() *standalone.Server {
		t.Helper()
		local, closeApp := context.WithCancel(ctx)
		host, err := standalone.Start(local, standalone.Config{ListenAddress: "127.0.0.1:0", DrainTimeout: 2 * time.Second}, adapter.Config{
			AttachBroker: adapter.WithValkey(valkey.Config{Mode: valkey.Standalone, Endpoints: []string{address}, Namespace: ns, TLS: tlsConfig, AuthCredentials: credentials, ConnectTimeout: 500 * time.Millisecond, IOTimeout: 500 * time.Millisecond}),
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
	type observedClient struct{ flags, user string }
	clientIDs := func() map[string]observedClient {
		t.Helper()
		raw, err := f.call(0, "CLIENT", "LIST")
		if err != nil {
			t.Fatal("unable to inspect owned broker connections")
		}
		result := map[string]observedClient{}
		for _, line := range strings.Split(raw, "\n") {
			if !strings.Contains(" "+line+" ", " user="+username+" ") && !strings.Contains(" "+line+" ", " user="+successor+" ") {
				continue
			}
			fields := map[string]string{}
			for _, field := range strings.Fields(line) {
				key, value, ok := strings.Cut(field, "=")
				if ok {
					fields[key] = value
				}
			}
			if fields["id"] != "" {
				result[fields["id"]] = observedClient{fields["flags"], fields["user"]}
			}
		}
		return result
	}
	authCalls := func() int {
		t.Helper()
		raw, err := f.call(0, "INFO", "commandstats")
		if err != nil {
			t.Fatal("unable to inspect owned authentication counters")
		}
		for _, line := range strings.Split(raw, "\r\n") {
			if c, ok := strings.CutPrefix(line, "cmdstat_auth:calls="); ok {
				count, _, _ := strings.Cut(c, ",")
				n, err := strconv.Atoi(count)
				if err != nil {
					t.Fatal("invalid observed AUTH count")
				}
				return n
			}
		}
		return 0
	}
	before := clientIDs()
	initialAuth := authCalls()
	if len(before) < 2 || !time.Now().Before(next) {
		t.Fatal("owned broker clients not warm before refresh")
	}
	if ack, err := f.call(0, "ACL", "SETUSER", successor, "on", ">"+second, "~*", "&*", "+@all"); err != nil || ack != "OK" {
		t.Fatal("owned synthetic successor ACL failed")
	}
	if ack, err := f.call(0, "ACL", "SETUSER", username, "<"+first); err != nil || ack != "OK" {
		t.Fatal("remove old synthetic login failed")
	}
	phase.Store(true)
	deadline := time.Now().Add(4 * time.Second)
	for int(refreshes.Load()) < 1 || authCalls() <= initialAuth {
		if time.Now().After(deadline) {
			t.Fatal("no confirmed credential refresh AUTH")
		}
		time.Sleep(25 * time.Millisecond)
	}
	time.Sleep(900 * time.Millisecond)
	refreshed := int(refreshes.Load())
	authDelta := authCalls() - initialAuth
	if refreshed != authDelta || authDelta > len(before) {
		t.Fatalf("unexpected alignment: prior clients=%d AUTH delta=%d callbacks=%d", len(before), authDelta, refreshed)
	}
	after := clientIDs()
	if len(after) != len(before) {
		t.Fatal("owned broker socket count changed")
	}
	var subscriptions, others, subscriptionRotated, otherRotated int
	for id, entry := range before {
		current, ok := after[id]
		if !ok {
			t.Fatal("original broker socket was replaced")
		}
		if strings.Contains(entry.flags, "P") {
			subscriptions++
			if current.user == successor {
				subscriptionRotated++
			}
		} else {
			others++
			if current.user == successor {
				otherRotated++
			}
		}
	}
	if subscriptions == 0 || subscriptionRotated != subscriptions || otherRotated != others || subscriptionRotated+otherRotated != authDelta {
		t.Fatal("known broker connections did not all change credentials in place")
	}
	t.Logf("original subscription sockets reauthenticated %d/%d; other original sockets %d/%d", subscriptionRotated, subscriptions, otherRotated, others)
	old.expect(t, topic, marker("after-in-place-refresh"))
	t.Logf("native retained WebSocket and all %d broker TLS connection IDs preserved across fresh AUTH", len(before))
}

func startOwnedStandaloneTLSValkey(t *testing.T, ctx context.Context) (*clusterLocalFixture, *tls.Config, string) {
	t.Helper()
	dir := t.TempDir()
	binary := clusterLocalBinary(t, dir)
	ca := issueClusterCert(t, dir, 1, nil)
	cert := issueClusterCert(t, dir, 2, &ca)
	client := issueClusterCert(t, dir, 3, &ca)
	pair, err := tls.LoadX509KeyPair(client.certPath, client.keyPath)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, Certificates: []tls.Certificate{pair}}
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
	f := &clusterLocalFixture{ctx: ctx, tls: tlsConfig, nodes: []clusterLocalPeer{{addr: address, cert: cert.cert}}}
	func() {
		t.Helper()
		directory := t.TempDir()
		config := fmt.Sprintf("bind 127.0.0.1\nprotected-mode yes\nport 0\ntls-port %s\ntls-protocols \"TLSv1.2 TLSv1.3\"\ntls-cert-file %q\ntls-key-file %q\ntls-ca-cert-file %q\ntls-auth-clients yes\ncluster-enabled no\nsave \"\"\nappendonly no\ndaemonize no\n", port, cert.certPath, cert.keyPath, ca.certPath)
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
			got, err := f.call(0, "PING")
			return err == nil && got == "PONG"
		})
	}()
	return f, tlsConfig, address
}
