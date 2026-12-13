package cognito

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const loaderIssuer = "https://cognito-idp.us-east-1.amazonaws.com/us-east-1_Example"

type refreshClock struct {
	mu sync.Mutex
	at time.Time
}

func (c *refreshClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *refreshClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(d)
}

func loaderConfig() Config {
	c := testConfig()
	c.Issuer = loaderIssuer
	return c
}

func startTLSLoader(t *testing.T, cfg Config, clock func() time.Time, handler http.Handler) (*Verifier, *JWKSLoader) {
	t.Helper()
	return tlsLoaderWithOwner(t, t.Context(), cfg, clock, handler)
}

func tlsLoaderWithOwner(t *testing.T, owner context.Context, cfg Config, clock func() time.Time, handler http.Handler) (*Verifier, *JWKSLoader) {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	transport := server.Client().Transport.(*http.Transport).Clone()
	transport.TLSClientConfig = transport.TLSClientConfig.Clone()
	// The fixture still validates its own certificate and cannot dial any other target.
	// 测试仍校验本地证书，且不能连接任何其他目标。
	transport.TLSClientConfig.ServerName = "127.0.0.1"
	transport.Proxy = nil
	transport.DisableCompression = true
	transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
	}
	t.Cleanup(transport.CloseIdleConnections)
	v := startVerifier(t, cfg)
	l, err := newJWKSLoader(owner, v, clock, transport)
	if err != nil {
		t.Fatal(err)
	}
	return v, l
}

func TestCognitoFixedJWKSAddress(t *testing.T) {
	for _, issuer := range []string{
		loaderIssuer,
		"https://issuer-cognito-idp.us-east-1.amazonaws.com/us-east-1_Example",
		"https://cognito-idp.cn-north-1.amazonaws.com.cn/cn-north-1_Example",
	} {
		address, err := cognitoJWKSAddress(issuer)
		if err != nil || address.String() != issuer+jwksSuffix {
			t.Fatalf("issuer %s => %v %v", issuer, address, err)
		}
	}
	for _, issuer := range []string{
		"http" + strings.TrimPrefix(loaderIssuer, "https"),
		loaderIssuer + "/", loaderIssuer + "?", loaderIssuer + "#", loaderIssuer + "/../another",
		"https://a@cognito-idp.us-east-1.amazonaws.com/us-east-1_Example",
		"https://cognito-idp.us-east-1.amazonaws.com:443/us-east-1_Example",
		"https://cognito-idp.us-east-1.amazonaws.com./us-east-1_Example",
		"https://cognito-idp.us-east-1.amazonaws.com.invalid/us-east-1_Example",
		"https://cognito-idp.us-east-1.amazonaws.com/us-west-1_Example",
		"https://cognito-idp.us-east-1.amazonaws.com/us-east-1_%45xample",
		"https://cognito-idp.cn-north-1.amazonaws.com/cn-north-1_Example",
		"https://127.0.0.1/us-east-1_Example",
		"https://[::1]/us-east-1_Example",
		"https://issuer.example.invalid/us-east-1_Example",
	} {
		if _, err := cognitoJWKSAddress(issuer); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("invalid issuer %q accepted: %v", issuer, err)
		}
	}
	v := startVerifier(t, loaderConfig())
	if _, err := NewJWKSLoader(t.Context(), v); err != nil {
		t.Fatalf("valid production config rejected: %v", err)
	}
	if _, err := NewJWKSLoader(t.Context(), nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil verifier accepted: %v", err)
	}
}

func TestCognitoDNSIsolation(t *testing.T) {
	public := netip.MustParseAddr("8.8.8.8")
	if !publicJWKSAddresses([]netip.Addr{public, netip.MustParseAddr("2606:4700::1111")}) {
		t.Fatal("globally routed addresses should remain eligible")
	}
	for _, blocked := range []string{"127.0.0.1", "::ffff:127.0.0.1", "10.0.0.7", "169.254.169.254", "100.64.10.1", "::1", "fd00::1", "::10.0.0.1", "2001:db8::1", "203.0.113.4"} {
		if publicJWKSAddresses([]netip.Addr{public, netip.MustParseAddr(blocked)}) {
			t.Errorf("mixed answer containing %s escaped the address gate", blocked)
		}
	}
	if publicJWKSAddresses(nil) || publicJWKSAddresses(make([]netip.Addr, jwksMaxDNSAddresses+1)) {
		t.Fatal("invalid DNS count accepted")
	}
}

func TestRefreshTLSOneFlightRotationAndNoTokenIO(t *testing.T) {
	clock := &refreshClock{at: testTime()}
	first := newRSA(t)
	second := newRSA(t)
	rawFirst := encodeKeys(t, keyFor("current", first))
	rawSecond := encodeKeys(t, keyFor("rotated", second))
	var requests atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	v, loader := startTLSLoader(t, loaderConfig(), clock.now, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		n := requests.Add(1)
		if req.TLS == nil || req.Host != "cognito-idp.us-east-1.amazonaws.com" || req.URL.Path != "/us-east-1_Example"+jwksSuffix ||
			req.URL.RawQuery != "" || req.Method != http.MethodGet || req.Header.Get("Authorization") != "" {
			t.Errorf("unexpected fetch: %s %s %s", req.Method, req.Host, req.URL)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/jwk-set+json")
		if n == 1 {
			close(started)
			select {
			case <-release:
			case <-req.Context().Done():
				return
			}
			_, _ = w.Write(rawFirst)
		} else {
			_, _ = w.Write(rawSecond)
		}
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	firstCtx, firstCancel := context.WithCancel(ctx)
	firstWaiter := make(chan error, 1)
	go func() { firstWaiter <- loader.Refresh(firstCtx) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("TLS fixture never started")
	}
	var callers sync.WaitGroup
	results := make(chan error, 24)
	for range cap(results) {
		callers.Go(func() { results <- loader.Refresh(ctx) })
	}
	firstCancel()
	if err := <-firstWaiter; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiter cancellation: %v", err)
	}
	close(release)
	callers.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	if requests.Load() != 1 {
		t.Fatalf("concurrent or cooldown calls made %d HTTP requests", requests.Load())
	}

	claims := accessClaims()
	claims.Issuer = loaderIssuer
	current := signToken(t, "RS256", first, "current", claims)
	unknown := signToken(t, "RS256", second, "rotated", claims)
	if _, err := v.Verify(ctx, current, clock.now()); err != nil {
		t.Fatalf("current key not installed: %v", err)
	}
	if _, err := v.Verify(ctx, unknown, clock.now()); !errors.Is(err, ErrInvalidToken) || requests.Load() != 1 {
		t.Fatalf("unknown kid should fail without a fetch, got %v, %d calls", err, requests.Load())
	}
	clock.advance(jwksMaxCooldown)
	if err := loader.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Verify(ctx, unknown, clock.now()); err != nil {
		t.Fatalf("rotated key was not installed: %v", err)
	}
	if _, err := v.Verify(ctx, current, clock.now()); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("removed key still authorized: %v", err)
	}
}

func TestRefreshRedirectBodyAndStaleFailure(t *testing.T) {
	clock := &refreshClock{at: testTime()}
	cfg := loaderConfig()
	cfg.MaxKeyAge = 30 * time.Second
	key := newRSA(t)
	raw := encodeKeys(t, keyFor("stable", key))
	var requests atomic.Int32
	var mode atomic.Int32
	v, loader := startTLSLoader(t, cfg, clock.now, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		requests.Add(1)
		if req.URL.Path != "/us-east-1_Example"+jwksSuffix {
			t.Errorf("redirect was followed: %s", req.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		switch mode.Load() {
		case 1:
			http.Redirect(w, req, "/redirect-trap", http.StatusTemporaryRedirect)
		case 2:
			w.(http.Flusher).Flush()
			_, _ = io.WriteString(w, strings.Repeat(" ", maxJWKSBytes+1))
		case 3:
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(raw)
		case 4:
			_, _ = io.WriteString(w, `{"keys":[]}`)
		default:
			_, _ = w.Write(raw)
		}
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := loader.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	before := v.keys.Load()
	for i := int32(1); i <= 4; i++ {
		mode.Store(i)
		clock.advance(jwksMaxCooldown)
		err := loader.Refresh(ctx)
		if i <= 3 && !errors.Is(err, ErrKeySetUnavailable) || i == 4 && !errors.Is(err, ErrInvalidKeySet) {
			t.Fatalf("failure mode %d installed a snapshot or returned wrong error: %v", i, err)
		}
		if v.keys.Load() != before || requests.Load() != i+1 {
			t.Fatalf("failure mode %d updated the snapshot or fetched an unexpected address", i)
		}
		if retry := loader.Refresh(ctx); retry != err || requests.Load() != i+1 {
			t.Fatalf("failure mode %d bypassed retry coalescing: %v", i, retry)
		}
	}
	claims := accessClaims()
	claims.Issuer = loaderIssuer
	token := signToken(t, "RS256", key, "stable", claims)
	if _, err := v.Verify(ctx, token, clock.now()); err != nil {
		t.Fatalf("last good key should remain valid within its unchanged age: %v", err)
	}
	clock.advance(10 * time.Second)
	if _, err := v.Verify(ctx, token, clock.now()); !errors.Is(err, ErrKeySetUnavailable) {
		t.Fatalf("failed fetch extended expired trust: %v", err)
	}
}

func TestRefreshRejectsDelayedReplyAfterTrustedReplacement(t *testing.T) {
	clock := &refreshClock{at: testTime()}
	old := encodeKeys(t, keyFor("old", newRSA(t)))
	newer := encodeKeys(t, keyFor("new", newRSA(t)))
	started, release := make(chan struct{}), make(chan struct{})
	v, loader := startTLSLoader(t, loaderConfig(), clock.now, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		close(started)
		select {
		case <-release:
		case <-req.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(old)
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- loader.Refresh(ctx) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	clock.advance(time.Second)
	if err := v.ReplaceJWKS(newer, clock.now()); err != nil {
		t.Fatal(err)
	}
	expected := v.keys.Load()
	close(release)
	if err := <-result; !errors.Is(err, ErrInvalidKeySet) || v.keys.Load() != expected {
		t.Fatalf("late fetch replaced newer trust: %v", err)
	}
	clock.advance(-2 * time.Second)
	if err := loader.Refresh(ctx); !errors.Is(err, ErrKeySetUnavailable) {
		t.Fatalf("clock rollback accepted: %v", err)
	}
}

func TestRefreshResponseDeadline(t *testing.T) {
	cfg := loaderConfig()
	cfg.MaxKeyAge = 600 * time.Millisecond
	requestDone := make(chan struct{}, 1)
	_, loader := startTLSLoader(t, cfg, time.Now, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.(http.Flusher).Flush()
		select {
		case <-req.Context().Done():
		case <-time.After(time.Second):
		}
		requestDone <- struct{}{}
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	start := time.Now()
	if err := loader.Refresh(ctx); !errors.Is(err, ErrKeySetUnavailable) || time.Since(start) >= time.Second {
		t.Fatal(fmt.Errorf("streamed response was not bounded: %w", err))
	}
	select {
	case <-requestDone:
	case <-ctx.Done():
		t.Fatal("TLS fixture did not observe request cancellation")
	}
}

func TestRefreshOwnerCancellationClosesPhysicalTLSRequest(t *testing.T) {
	owner, stop := context.WithCancel(t.Context())
	defer stop()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	started, serverCanceled := make(chan struct{}), make(chan struct{})
	raw := encodeKeys(t, keyFor("canceled", newRSA(t)))
	var requests atomic.Int32
	v, loader := tlsLoaderWithOwner(t, owner, loaderConfig(), time.Now, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if requests.Add(1) != 1 {
			t.Error("a canceled owner started another physical refresh")
			return
		}
		close(started)
		select {
		case <-req.Context().Done():
			close(serverCanceled)
		case <-ctx.Done():
		}
		w.Header().Set("Content-Type", "application/jwk-set+json")
		_, _ = w.Write(raw)
	}))
	waiter := make(chan error, 1)
	go func() { waiter <- loader.Refresh(ctx) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("TLS fixture never received the refresh")
	}
	loader.mu.Lock()
	flight := loader.flight
	loader.mu.Unlock()
	if flight == nil {
		t.Fatal("fixture did not witness a physical refresh in flight")
	}
	stop()
	prompt, stopPrompt := context.WithTimeout(ctx, time.Second)
	defer stopPrompt()
	for _, done := range []<-chan struct{}{serverCanceled, flight.done} {
		select {
		case <-done:
		case <-prompt.Done():
			t.Fatal("owner cancellation did not stop the physical TLS fetch before its independent timeout")
		}
	}
	if err := <-waiter; !errors.Is(err, context.Canceled) {
		t.Fatalf("refresh wait did not observe its owner cancellation: %v", err)
	}
	if err := loader.Refresh(ctx); !errors.Is(err, context.Canceled) || v.keys.Load() != nil || requests.Load() != 1 {
		t.Fatalf("stopped owner refreshed or published a snapshot: %v", err)
	}
}

func TestRefreshRejectsReplyOlderThanKeyAge(t *testing.T) {
	clock := &refreshClock{at: testTime()}
	cfg := loaderConfig()
	cfg.MaxKeyAge = 10 * time.Second
	raw := encodeKeys(t, keyFor("late", newRSA(t)))
	v, loader := startTLSLoader(t, cfg, clock.now, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		clock.advance(cfg.MaxKeyAge)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
	}))
	if err := loader.Refresh(t.Context()); !errors.Is(err, ErrKeySetUnavailable) || v.keys.Load() != nil {
		t.Fatalf("accepted a reply after its original age limit: %v", err)
	}
}

func TestJWKSDialPinsValidatedLiteral(t *testing.T) {
	host := "issuer-cognito-idp.us-east-1.amazonaws.com"
	addr := net.JoinHostPort(host, "443")
	var queried, attempted int
	resolve := func(_ context.Context, family, name string) ([]netip.Addr, error) {
		queried++
		if family != "ip" || name != host {
			t.Fatalf("resolver received alternate target %s %s", family, name)
		}
		return []netip.Addr{netip.MustParseAddr("8.8.8.8"), netip.MustParseAddr("2606:4700::1111")}, nil
	}
	dial := func(_ context.Context, network, destination string) (net.Conn, error) {
		attempted++
		if wanted := []string{"8.8.8.8:443", "[2606:4700::1111]:443"}[attempted-1]; network != "tcp" || destination != wanted {
			t.Fatalf("expected literal %s, got %s %s", wanted, network, destination)
		}
		if attempted == 1 {
			return nil, errors.New("synthetic first address failure")
		}
		conn, remote := net.Pipe()
		t.Cleanup(func() { _ = remote.Close() })
		return conn, nil
	}
	boundDial := bindJWKSDial(host, resolve, dial)
	if _, err := boundDial(t.Context(), "tcp", "host.invalid:443"); !errors.Is(err, ErrKeySetUnavailable) || queried != 0 || attempted != 0 {
		t.Fatalf("alternate address reached resolver/dial: %d %d %v", queried, attempted, err)
	}
	conn, err := boundDial(t.Context(), "tcp", addr)
	if err != nil || queried != 1 || attempted != 2 {
		t.Fatalf("unexpected literal dial result: %d %d %v", queried, attempted, err)
	}
	_ = conn.Close()
	unsafe := bindJWKSDial(host, func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("8.8.8.8"), netip.MustParseAddr("127.0.0.1")}, nil
	}, func(context.Context, string, string) (net.Conn, error) {
		t.Fatal("mixed unsafe resolution reached the dialer")
		return nil, nil
	})
	if _, err := unsafe(t.Context(), "tcp", addr); !errors.Is(err, ErrKeySetUnavailable) {
		t.Fatalf("unsafe resolution returned %v", err)
	}
}
