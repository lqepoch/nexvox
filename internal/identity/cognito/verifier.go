// Package cognito verifies Cognito access tokens using locally loaded issuer keys.
// Package cognito 使用本地加载的签发方公钥验证 Cognito 访问令牌。
package cognito

import (
	"context"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
)

var (
	// ErrInvalidConfig means the trusted verifier configuration is invalid.
	// ErrInvalidConfig 表示可信验证器配置无效。
	ErrInvalidConfig = errors.New("invalid Cognito verifier configuration")
	// ErrInvalidKeySet means the trusted key snapshot cannot be installed.
	// ErrInvalidKeySet 表示无法安装可信公钥快照。
	ErrInvalidKeySet = errors.New("invalid Cognito signing key snapshot")
	// ErrKeySetUnavailable means no currently valid key snapshot exists.
	// ErrKeySetUnavailable 表示不存在当前可用的公钥快照。
	ErrKeySetUnavailable = errors.New("Cognito signing keys unavailable")
	// ErrInvalidToken means the untrusted token failed verification or validation.
	// ErrInvalidToken 表示不可信令牌未通过验证或校验。
	ErrInvalidToken = errors.New("invalid Cognito access token")
)

const (
	maxTokenBytes = 16 * 1024
	maxJWKSBytes  = 64 * 1024
	maxKeys       = 32
	maxKeyIDBytes = 128
	maxScopeCount = 64
)

// Config pins one issuer and app client; Audience pins the optional resource server audience.
// Config 固定一个签发方和应用客户端；Audience 固定可选的资源服务受众。
type Config struct {
	Issuer         string
	ClientID       string
	Audience       string
	RequiredScopes []string
	MaxKeyAge      time.Duration
}

// Identity is the verified provider identity, not a local tenant grant or revocation check.
// Identity 是已验证的身份提供商身份，不代表本地租户授权，也不包含撤销校验。
type Identity struct {
	Issuer    string
	Subject   string
	ExpiresAt time.Time
}

type keySnapshot struct {
	fetchedAt time.Time
	keys      map[string]*rsa.PublicKey
}

// Verifier validates access tokens against a replaceable immutable key snapshot and performs no I/O.
// Verifier 从可替换的不可变公钥快照验证访问令牌，不执行 I/O。
type Verifier struct {
	config Config
	keys   atomic.Pointer[keySnapshot]
}

// New validates and copies the trusted policy. Load issuer keys before verifying requests.
// New 校验并复制可信策略；应在校验请求前加载签发方公钥。
func New(config Config) (*Verifier, error) {
	issuer, err := url.Parse(config.Issuer)
	if err != nil || issuer.Scheme != "https" || issuer.Hostname() == "" ||
		issuer.User != nil || issuer.ForceQuery || issuer.RawQuery != "" ||
		strings.Contains(config.Issuer, "#") || config.ClientID == "" ||
		config.MaxKeyAge <= 0 || len(config.RequiredScopes) > maxScopeCount {
		return nil, ErrInvalidConfig
	}
	for _, scope := range config.RequiredScopes {
		if scope == "" || strings.ContainsAny(scope, " \t\r\n") {
			return nil, ErrInvalidConfig
		}
	}
	config.RequiredScopes = slices.Clone(config.RequiredScopes)
	return &Verifier{config: config}, nil
}

// ReplaceJWKS installs a strictly newer snapshot obtained through the trusted issuer refresh path.
// ReplaceJWKS 安装可信签发方刷新流程取得的更新快照，拒绝相同或更旧的快照。
// Failed replacements leave the prior snapshot intact until its normal expiry.
// 替换失败不影响原快照，原快照仍按原有效期到期。
func (v *Verifier) ReplaceJWKS(raw []byte, fetchedAt time.Time) error {
	if fetchedAt.IsZero() || len(raw) == 0 || len(raw) > maxJWKSBytes {
		return ErrInvalidKeySet
	}
	// Limit the entry count before the library parses any cryptographic material.
	// 先限制条目数量，再由库解析密码学材料。
	var set struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if err := json.Unmarshal(raw, &set); err != nil || len(set.Keys) == 0 || len(set.Keys) > maxKeys {
		return ErrInvalidKeySet
	}
	keys := make(map[string]*rsa.PublicKey, len(set.Keys))
	for _, encoded := range set.Keys {
		var key jose.JSONWebKey
		if err := json.Unmarshal(encoded, &key); err != nil {
			return ErrInvalidKeySet
		}
		pub, ok := key.Key.(*rsa.PublicKey)
		if !ok || pub.N == nil || pub.N.BitLen() < 2048 || pub.N.BitLen() > 4096 ||
			pub.E < 3 || pub.E%2 == 0 || pub.E > 1<<31-1 ||
			key.Use != "sig" || key.Algorithm != string(jose.RS256) ||
			len(key.KeyID) == 0 || len(key.KeyID) > maxKeyIDBytes || keys[key.KeyID] != nil {
			return ErrInvalidKeySet
		}
		keys[key.KeyID] = pub
	}
	next := &keySnapshot{fetchedAt: fetchedAt.UTC(), keys: keys}
	for {
		prior := v.keys.Load()
		if prior != nil && !next.fetchedAt.After(prior.fetchedAt) {
			return ErrInvalidKeySet
		}
		if v.keys.CompareAndSwap(prior, next) {
			return nil
		}
	}
}

type tokenClaims struct {
	jwt.Claims
	ClientID string `json:"client_id"`
	TokenUse string `json:"token_use"`
	Scope    string `json:"scope"`
}

// Verify authenticates an access token at the supplied time. An unknown kid cannot trigger a key refresh.
// Verify 在明确的校验时刻验证访问令牌；未知 kid 不会触发公钥刷新。
func (v *Verifier) Verify(ctx context.Context, raw string, now time.Time) (Identity, error) {
	if ctx == nil || now.IsZero() || len(raw) == 0 || len(raw) > maxTokenBytes {
		return Identity{}, ErrInvalidToken
	}
	if err := ctx.Err(); err != nil {
		return Identity{}, err
	}
	now = now.UTC()
	snapshot := v.keys.Load()
	if snapshot == nil || now.Before(snapshot.fetchedAt) || now.Sub(snapshot.fetchedAt) >= v.config.MaxKeyAge {
		return Identity{}, ErrKeySetUnavailable
	}
	token, err := jwt.ParseSigned(raw, []jose.SignatureAlgorithm{jose.RS256})
	if err != nil || len(token.Headers) != 1 {
		return Identity{}, ErrInvalidToken
	}
	header := token.Headers[0]
	if header.JSONWebKey != nil || len(header.KeyID) == 0 || len(header.KeyID) > maxKeyIDBytes {
		return Identity{}, ErrInvalidToken
	}
	key := snapshot.keys[header.KeyID]
	if key == nil {
		return Identity{}, ErrInvalidToken
	}

	var claims tokenClaims
	if token.Claims(key, &claims) != nil ||
		claims.Subject == "" || claims.TokenUse != "access" || claims.ClientID != v.config.ClientID ||
		claims.Expiry == nil || !now.Before(claims.Expiry.Time()) {
		return Identity{}, ErrInvalidToken
	}
	expected := jwt.Expected{Issuer: v.config.Issuer, Time: now}
	if v.config.Audience != "" {
		expected.AnyAudience = jwt.Audience{v.config.Audience}
	}
	if claims.ValidateWithLeeway(expected, 0) != nil {
		return Identity{}, ErrInvalidToken
	}
	// OAuth scopes are space-delimited and compared literally.
	// OAuth 作用域以空格分隔，并按原文精确比对。
	scopes := strings.Split(claims.Scope, " ")
	if len(scopes) > maxScopeCount {
		return Identity{}, ErrInvalidToken
	}
	for _, required := range v.config.RequiredScopes {
		if !slices.Contains(scopes, required) {
			return Identity{}, ErrInvalidToken
		}
	}
	if err := ctx.Err(); err != nil {
		return Identity{}, err
	}
	// An in-flight verification must not succeed against a snapshot already replaced.
	// 正在执行的校验不得依据已被替换的公钥快照成功。
	if v.keys.Load() != snapshot {
		return Identity{}, ErrKeySetUnavailable
	}
	return Identity{Issuer: claims.Issuer, Subject: claims.Subject, ExpiresAt: claims.Expiry.Time().UTC()}, nil
}
