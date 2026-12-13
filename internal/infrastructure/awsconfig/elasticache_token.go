package awsconfig

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	signer "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

const emptyPayloadSHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

var (
	// ErrElastiCacheToken omits provider details and signed material.
	// ErrElastiCacheToken 不泄露凭证提供方细节和签名材料。
	ErrElastiCacheToken = errors.New("ElastiCache IAM token unavailable")
	cacheIDPattern      = regexp.MustCompile(`^[a-z][a-z0-9-]{0,39}$`)
	cacheRegionPattern  = regexp.MustCompile(`^[a-z]{2}-[a-z]+-[1-9][0-9]?$`)
)

// ElastiCacheScope selects one replication group and its exact IAM user.
// ElastiCacheScope 选择一个复制组及其确切 IAM 用户。
type ElastiCacheScope struct {
	ReplicationGroup string
	User             string
	Region           string
}

// ElastiCacheToken is sensitive and may only be handed to the approved TLS connection.
// ElastiCacheToken 是敏感数据，只能交给获准的 TLS 连接。
type ElastiCacheToken struct {
	Username     string
	password     string
	RefreshAfter time.Time
	ExpiresAt    time.Time
}

// Password deliberately exposes the token only to the TLS credential handoff.
// Password 显式地仅向 TLS 凭证交接调用方提供口令令牌。
func (t ElastiCacheToken) Password() string { return t.password }

// String and GoString prevent accidental formatting of a credential.
// String 和 GoString 防止凭证被日志格式化输出。
func (ElastiCacheToken) String() string     { return "ElastiCacheToken{redacted}" }
func (t ElastiCacheToken) GoString() string { return t.String() }

// ElastiCachePresigner signs locally; the caller supplies the trusted credential source and endpoint policy.
// ElastiCachePresigner 在本地签名；调用方提供受信凭证来源和端点策略。
type ElastiCachePresigner struct {
	scope    ElastiCacheScope
	provider aws.CredentialsProvider
	now      func() time.Time
	signer   *signer.Signer
	timeout  time.Duration
}

// NewElastiCachePresigner does not load default credentials, dial endpoints or authorize a managed deployment.
// NewElastiCachePresigner 不加载默认凭证、不连接端点，也不授权部署托管服务。
func NewElastiCachePresigner(scope ElastiCacheScope, provider aws.CredentialsProvider, timeout time.Duration) (*ElastiCachePresigner, error) {
	if provider == nil || !cacheIDPattern.MatchString(scope.ReplicationGroup) || !cacheIDPattern.MatchString(scope.User) ||
		strings.HasSuffix(scope.ReplicationGroup, "-") || strings.HasSuffix(scope.User, "-") ||
		strings.Contains(scope.ReplicationGroup, "--") || !cacheRegionPattern.MatchString(scope.Region) ||
		strings.HasPrefix(scope.Region, "cn-") || timeout <= 0 || timeout > 3*time.Second {
		return nil, ErrElastiCacheToken
	}
	return &ElastiCachePresigner{scope: scope, provider: provider, now: time.Now, signer: signer.NewSigner(), timeout: timeout}, nil
}

// Token signs an exact connect request under the lifetime of the caller and temporary credential.
// Token 在调用方和临时凭证允许的时限内签署确切的连接请求。
func (p *ElastiCachePresigner) Token(ctx context.Context) (ElastiCacheToken, error) {
	if p == nil || p.provider == nil || ctx == nil || ctx.Err() != nil {
		return ElastiCacheToken{}, ErrElastiCacheToken
	}
	op, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	creds, err := p.provider.Retrieve(op)
	if err != nil || op.Err() != nil || !creds.HasKeys() || !creds.CanExpire || creds.SessionToken == "" {
		return ElastiCacheToken{}, ErrElastiCacheToken
	}
	start := p.now().UTC().Truncate(time.Second)
	if start.IsZero() || !creds.Expires.After(start) {
		return ElastiCacheToken{}, ErrElastiCacheToken
	}
	seconds := int(min(15*time.Minute, creds.Expires.Sub(start)-15*time.Second) / time.Second)
	if seconds < 30 {
		return ElastiCacheToken{}, ErrElastiCacheToken
	}
	u := url.URL{Scheme: "http", Host: p.scope.ReplicationGroup, Path: "/", RawQuery: url.Values{
		"Action": {"connect"}, "User": {p.scope.User}, "X-Amz-Expires": {strconv.Itoa(seconds)},
	}.Encode()}
	req, err := http.NewRequestWithContext(op, http.MethodGet, u.String(), nil)
	if err != nil {
		return ElastiCacheToken{}, ErrElastiCacheToken
	}
	signed, _, err := p.signer.PresignHTTP(op, creds, req, emptyPayloadSHA256, "elasticache", p.scope.Region, start)
	token, strip := strings.CutPrefix(signed, "http://")
	ttl := time.Duration(seconds) * time.Second
	refresh := start.Add(min(5*time.Minute, ttl/2))
	finish := p.now().UTC()
	if err != nil || !strip || finish.Before(start) || !finish.Before(refresh) || op.Err() != nil {
		return ElastiCacheToken{}, ErrElastiCacheToken
	}
	return ElastiCacheToken{Username: p.scope.User, password: token, RefreshAfter: refresh, ExpiresAt: start.Add(ttl)}, nil
}
