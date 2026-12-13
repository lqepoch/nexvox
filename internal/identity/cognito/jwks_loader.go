package cognito

import (
	"context"
	"crypto/tls"
	"io"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"
)

var (
	cognitoJWKSHost = regexp.MustCompile(`^(?:issuer-)?cognito-idp\.([a-z]{2}(?:-[a-z0-9]+)+-[0-9]+)\.amazonaws\.com(?:\.cn)?$`)
	cognitoPoolID   = regexp.MustCompile(`^[A-Za-z0-9]+$`)
)

const (
	jwksSuffix          = "/.well-known/jwks.json"
	jwksMaxAttempt      = 3 * time.Second
	jwksMaxCooldown     = 5 * time.Second
	jwksMaxHeaderBytes  = 16 * 1024
	jwksMaxDNSAddresses = 16
)

// JWKSLoader refreshes one verifier from its configured Cognito issuer, never from a token.
// JWKSLoader 仅从验证器配置的 Cognito 签发方刷新公钥，绝不根据令牌获取地址。
type JWKSLoader struct {
	verifier *Verifier
	owner    context.Context
	endpoint string
	client   *http.Client
	now      func() time.Time
	timeout  time.Duration
	cooldown time.Duration

	mu          sync.Mutex
	flight      *refreshFlight
	lastStarted time.Time
	lastErr     error
}

type refreshFlight struct {
	done chan struct{}
	err  error
}

// NewJWKSLoader binds the verifier's immutable issuer to the documented Cognito JWKS path.
// NewJWKSLoader 将验证器的不可变签发方绑定到 Cognito 官方 JWKS 路径。
// The owner context controls physical fetches; each caller controls only its wait.
// 所有者上下文管理实际获取操作；每个调用方只控制自己的等待。
// Call Refresh at startup and on a trusted cadence; never from an unknown-kid event.
// 应在启动及可信定时流程中调用 Refresh，不得由未知 kid 事件触发。
func NewJWKSLoader(owner context.Context, verifier *Verifier) (*JWKSLoader, error) {
	return newJWKSLoader(owner, verifier, time.Now, nil)
}

func newJWKSLoader(owner context.Context, verifier *Verifier, clock func() time.Time, rt http.RoundTripper) (*JWKSLoader, error) {
	if owner == nil || verifier == nil || clock == nil {
		return nil, ErrInvalidConfig
	}
	endpoint, err := cognitoJWKSAddress(verifier.config.Issuer)
	if err != nil {
		return nil, err
	}
	timeout := min(jwksMaxAttempt, verifier.config.MaxKeyAge/2)
	cooldown := min(jwksMaxCooldown, verifier.config.MaxKeyAge/4)
	if timeout <= 0 || cooldown <= 0 {
		return nil, ErrInvalidConfig
	}
	if rt == nil {
		rt = trustedJWKSTransport(endpoint.Hostname(), timeout)
	}
	return &JWKSLoader{
		verifier: verifier, owner: owner, endpoint: endpoint.String(), now: clock, timeout: timeout, cooldown: cooldown,
		client: &http.Client{
			Transport: rt,
			Timeout:   timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func cognitoJWKSAddress(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	// Exact serialization rejects ports, user info, percent-encoding, queries, and fragments.
	// 严格匹配序列化结果，拒绝端口、用户信息、转义、查询参数与锚点。
	if err != nil || u.Host == "" || u.Scheme != "https" || raw != "https://"+u.Host+u.Path {
		return nil, ErrInvalidConfig
	}
	m := cognitoJWKSHost.FindStringSubmatch(u.Host)
	if m == nil || strings.HasPrefix(m[1], "cn-") != strings.HasSuffix(u.Host, ".com.cn") || len(u.Path) > 129 {
		return nil, ErrInvalidConfig
	}
	poolSuffix, ok := strings.CutPrefix(u.Path, "/"+m[1]+"_")
	if !ok || !cognitoPoolID.MatchString(poolSuffix) {
		return nil, ErrInvalidConfig
	}
	return &url.URL{Scheme: "https", Host: u.Host, Path: u.Path + jwksSuffix}, nil
}

func trustedJWKSTransport(host string, timeout time.Duration) *http.Transport {
	return &http.Transport{
		// Never inherit process proxy settings or re-resolve a selected address during dialing.
		// 不继承进程代理设置，拨号时不再解析已经选定的地址。
		DialContext:            bindJWKSDial(host, net.DefaultResolver.LookupNetIP, (&net.Dialer{Timeout: timeout}).DialContext),
		TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS12, ServerName: host},
		TLSHandshakeTimeout:    timeout,
		ResponseHeaderTimeout:  timeout,
		MaxResponseHeaderBytes: jwksMaxHeaderBytes,
		MaxConnsPerHost:        1,
		MaxIdleConns:           1,
		IdleConnTimeout:        30 * time.Second,
		DisableCompression:     true,
	}
}

func bindJWKSDial(
	host string,
	lookup func(context.Context, string, string) ([]netip.Addr, error),
	dial func(context.Context, string, string) (net.Conn, error),
) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		if network != "tcp" || address != net.JoinHostPort(host, "443") {
			return nil, ErrKeySetUnavailable
		}
		addresses, err := lookup(ctx, "ip", host)
		if err != nil || !publicJWKSAddresses(addresses) {
			return nil, ErrKeySetUnavailable
		}
		for _, ip := range addresses {
			conn, err := dial(ctx, "tcp", net.JoinHostPort(ip.Unmap().String(), "443"))
			if err == nil {
				return conn, nil
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
		}
		return nil, ErrKeySetUnavailable
	}
}

var globallyRoutedIPv6 = netip.MustParsePrefix("2000::/3")

var unsupportedJWKSAddresses = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("100::/64"),
	netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
}

func publicJWKSAddresses(addresses []netip.Addr) bool {
	if len(addresses) == 0 || len(addresses) > jwksMaxDNSAddresses {
		return false
	}
	for _, entry := range addresses {
		ip := entry.Unmap()
		if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.Zone() != "" || (ip.Is6() && !globallyRoutedIPv6.Contains(ip)) {
			return false
		}
		for _, blocked := range unsupportedJWKSAddresses {
			if blocked.Contains(ip) {
				return false
			}
		}
	}
	return true
}

// Refresh shares one bounded network operation across concurrent callers.
// Refresh 让并发调用共享同一个有时限的网络操作。
// Canceling a caller stops its wait, not the shared operation. Failures never extend key age.
// 取消单个调用仅停止其等待，不中断共享操作。失败不会延长密钥有效期。
func (l *JWKSLoader) Refresh(ctx context.Context) error {
	if l == nil || l.owner == nil || ctx == nil {
		return ErrInvalidConfig
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := l.owner.Err(); err != nil {
		return err
	}

	l.mu.Lock()
	flight := l.flight
	if flight == nil {
		start := l.now().UTC()
		if start.IsZero() || (!l.lastStarted.IsZero() && start.Before(l.lastStarted)) {
			l.mu.Unlock()
			return ErrKeySetUnavailable
		}
		if !l.lastStarted.IsZero() && start.Sub(l.lastStarted) < l.cooldown {
			err := l.lastErr
			if err == nil {
				snapshot := l.verifier.keys.Load()
				if snapshot == nil || start.Before(snapshot.fetchedAt) || start.Sub(snapshot.fetchedAt) >= l.verifier.config.MaxKeyAge {
					err = ErrKeySetUnavailable
				}
			}
			l.mu.Unlock()
			return err
		}
		flight = &refreshFlight{done: make(chan struct{})}
		l.flight, l.lastStarted = flight, start
		go l.runRefresh(flight, start)
	}
	l.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-l.owner.Done():
		return l.owner.Err()
	case <-flight.done:
		if err := l.owner.Err(); err != nil {
			return err
		}
		return flight.err
	}
}

func (l *JWKSLoader) runRefresh(flight *refreshFlight, started time.Time) {
	ctx, cancel := context.WithTimeout(l.owner, l.timeout)
	defer cancel()
	err := l.fetch(ctx, started)
	l.mu.Lock()
	defer l.mu.Unlock()
	flight.err, l.lastErr, l.flight = err, err, nil
	close(flight.done)
}

func (l *JWKSLoader) fetch(ctx context.Context, started time.Time) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, l.endpoint, nil)
	if err != nil {
		return ErrInvalidConfig
	}
	req.Header.Set("Accept", "application/json, application/jwk-set+json")
	resp, err := l.client.Do(req)
	if err != nil {
		return ErrKeySetUnavailable
	}
	defer resp.Body.Close()

	contentType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || (contentType != "application/json" && contentType != "application/jwk-set+json") ||
		resp.StatusCode != http.StatusOK || resp.ContentLength > maxJWKSBytes ||
		(resp.Header.Get("Content-Encoding") != "" && resp.Header.Get("Content-Encoding") != "identity") {
		return ErrKeySetUnavailable
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxJWKSBytes+1))
	if err != nil || len(raw) > maxJWKSBytes || ctx.Err() != nil {
		return ErrKeySetUnavailable
	}
	now := l.now().UTC()
	// Use the trusted start time, not completion or response headers, when ordering snapshots.
	// 按可信的请求开始时刻排序快照，不使用请求完成时刻或响应头。
	if ctx.Err() != nil || now.Before(started) || now.Sub(started) >= l.verifier.config.MaxKeyAge {
		return ErrKeySetUnavailable
	}
	return l.verifier.ReplaceJWKS(raw, started)
}
