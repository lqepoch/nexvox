package cognito

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
)

const (
	testIssuer = "https://issuer.example.invalid/pool"
	testClient = "synthetic-client"
	testAud    = "https://game.example.invalid"
	testScope  = "game/chat"
)

func testConfig() Config {
	return Config{Issuer: testIssuer, ClientID: testClient, Audience: testAud, RequiredScopes: []string{testScope}, MaxKeyAge: time.Hour}
}

func testTime() time.Time { return time.Unix(1_800_000_000, 0).UTC() }

func newRSA(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func encodeKeys(t *testing.T, keys ...jose.JSONWebKey) []byte {
	t.Helper()
	raw, err := json.Marshal(jose.JSONWebKeySet{Keys: keys})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func keyFor(kid string, key *rsa.PrivateKey) jose.JSONWebKey {
	return jose.JSONWebKey{Key: &key.PublicKey, KeyID: kid, Algorithm: "RS256", Use: "sig"}
}

func accessClaims() tokenClaims {
	now := testTime()
	return tokenClaims{
		Claims:   jwt.Claims{Issuer: testIssuer, Subject: "player-123", Audience: jwt.Audience{testAud}, IssuedAt: jwt.NewNumericDate(now), Expiry: jwt.NewNumericDate(now.Add(time.Minute))},
		ClientID: testClient,
		TokenUse: "access",
		Scope:    "game/read " + testScope,
	}
}

func signToken(t *testing.T, alg jose.SignatureAlgorithm, key any, kid string, claims tokenClaims) string {
	t.Helper()
	opts := (&jose.SignerOptions{}).WithType("JWT")
	if kid != "" {
		opts.WithHeader("kid", kid)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: alg, Key: key}, opts)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := jwt.Signed(signer).Claims(claims).Serialize()
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func startVerifier(t *testing.T, config Config) *Verifier {
	t.Helper()
	v, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestInvalidConfig(t *testing.T) {
	for _, change := range []func(*Config){
		func(c *Config) { c.Issuer = "http://issuer.example.invalid" },
		func(c *Config) { c.Issuer += "?untrusted=true" },
		func(c *Config) { c.Issuer += "#" },
		func(c *Config) { c.ClientID = "" },
		func(c *Config) { c.MaxKeyAge = 0 },
		func(c *Config) { c.RequiredScopes = []string{"a b"} },
	} {
		config := testConfig()
		change(&config)
		if v, err := New(config); v != nil || !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("New accepted invalid configuration: %v", err)
		}
	}
}

func TestAccessTokenVerification(t *testing.T) {
	trusted := newRSA(t)
	untrusted := newRSA(t)
	config := testConfig()
	v := startVerifier(t, config)
	config.RequiredScopes[0] = "wrong scope from caller"
	if err := v.ReplaceJWKS(encodeKeys(t, keyFor("a", trusted)), testTime().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		mutate func(*tokenClaims)
		now    time.Time
		key    any
		alg    jose.SignatureAlgorithm
		kid    string
		ok     bool
	}{
		{"accepted", nil, testTime(), trusted, jose.RS256, "a", true},
		{"wrong issuer", func(c *tokenClaims) { c.Issuer += "-other" }, testTime(), trusted, jose.RS256, "a", false},
		{"wrong client", func(c *tokenClaims) { c.ClientID += "-other" }, testTime(), trusted, jose.RS256, "a", false},
		{"wrong audience", func(c *tokenClaims) { c.Audience = jwt.Audience{"other"} }, testTime(), trusted, jose.RS256, "a", false},
		{"missing audience", func(c *tokenClaims) { c.Audience = nil }, testTime(), trusted, jose.RS256, "a", false},
		{"missing subject", func(c *tokenClaims) { c.Subject = "" }, testTime(), trusted, jose.RS256, "a", false},
		{"ID token", func(c *tokenClaims) { c.TokenUse = "id" }, testTime(), trusted, jose.RS256, "a", false},
		{"scope count exceeded", func(c *tokenClaims) { c.Scope = testScope + strings.Repeat(" game/read", maxScopeCount) }, testTime(), trusted, jose.RS256, "a", false},
		{"scope prefix mismatch", func(c *tokenClaims) { c.Scope = testScope + "/extra" }, testTime(), trusted, jose.RS256, "a", false},
		{"missing expiration", func(c *tokenClaims) { c.Expiry = nil }, testTime(), trusted, jose.RS256, "a", false},
		{"exclusive expiry", nil, testTime().Add(time.Minute), trusted, jose.RS256, "a", false},
		{"before expiry", nil, testTime().Add(time.Minute - time.Nanosecond), trusted, jose.RS256, "a", true},
		{"future issuance", func(c *tokenClaims) { c.IssuedAt = jwt.NewNumericDate(testTime().Add(time.Second)) }, testTime(), trusted, jose.RS256, "a", false},
		{"not before", func(c *tokenClaims) { c.NotBefore = jwt.NewNumericDate(testTime().Add(time.Second)) }, testTime(), trusted, jose.RS256, "a", false},
		{"unknown key ID", nil, testTime(), trusted, jose.RS256, "unknown", false},
		{"missing key ID", nil, testTime(), trusted, jose.RS256, "", false},
		{"wrong signature", nil, testTime(), untrusted, jose.RS256, "a", false},
		{"unapproved algorithm", nil, testTime(), []byte(strings.Repeat("x", 32)), jose.HS256, "a", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			claims := accessClaims()
			if tc.mutate != nil {
				tc.mutate(&claims)
			}
			raw := signToken(t, tc.alg, tc.key, tc.kid, claims)
			got, err := v.Verify(t.Context(), raw, tc.now)
			if tc.ok {
				want := Identity{testIssuer, claims.Subject, claims.Expiry.Time().UTC()}
				if err != nil || got != want {
					t.Fatalf("Verify() = %v, %v; want verified identity", got, err)
				}
			} else if got != (Identity{}) || !errors.Is(err, ErrInvalidToken) {
				t.Fatalf("Verify() = %v, %v; want empty identity and ErrInvalidToken", got, err)
			}
		})
	}
}

func TestKeySnapshotBoundsAndRotation(t *testing.T) {
	key := newRSA(t)
	now := testTime()
	config := testConfig()
	config.Audience = ""
	v := startVerifier(t, config)
	claims := accessClaims()
	claims.Audience = nil
	a := signToken(t, jose.RS256, key, "a", claims)
	b := signToken(t, jose.RS256, key, "b", claims)
	aKeys := encodeKeys(t, keyFor("a", key))
	bKeys := encodeKeys(t, keyFor("b", key))
	verify := func(raw string, at time.Time, want error) {
		t.Helper()
		if _, err := v.Verify(t.Context(), raw, at); !errors.Is(err, want) {
			t.Fatalf("Verify() = %v; want %v", err, want)
		}
	}

	verify(a, now, ErrKeySetUnavailable)
	if err := v.ReplaceJWKS(aKeys, now); err != nil {
		t.Fatal(err)
	}
	verify(a, now, nil)
	verify(a, now.Add(-time.Nanosecond), ErrKeySetUnavailable)
	verify(a, now.Add(config.MaxKeyAge), ErrKeySetUnavailable)
	verify("", now, ErrInvalidToken)
	verify("bad-token", now, ErrInvalidToken)
	verify(strings.Repeat("x", maxTokenBytes+1), now, ErrInvalidToken)

	invalid := [][]byte{
		{}, []byte("{"), []byte(`{"keys":[]}`),
		bytes.Repeat([]byte(" "), maxJWKSBytes+1),
		[]byte(`{"keys":[` + strings.Repeat(`{},`, maxKeys) + `{}]}`),
		[]byte(`{"keys":[{"kty":"no-such-key-type"}]}`),
		encodeKeys(t, keyFor("a", key), keyFor("a", key)),
		encodeKeys(t, jose.JSONWebKey{Key: []byte("secret"), KeyID: "non-rsa", Algorithm: "HS256", Use: "sig"}),
		encodeKeys(t, jose.JSONWebKey{Key: &key.PublicKey, KeyID: "bad-use", Algorithm: "RS256", Use: "enc"}),
	}
	for _, raw := range invalid {
		if err := v.ReplaceJWKS(raw, now.Add(time.Second)); !errors.Is(err, ErrInvalidKeySet) {
			t.Fatalf("ReplaceJWKS accepted invalid set: %v", err)
		}
	}
	verify(a, now, nil)

	// A stale refresh cannot overwrite the current trusted key set.
	// 过期刷新结果不得覆盖当前的可信公钥集。
	if err := v.ReplaceJWKS(bKeys, now); !errors.Is(err, ErrInvalidKeySet) {
		t.Fatalf("same-age replacement = %v; want ErrInvalidKeySet", err)
	}
	if err := v.ReplaceJWKS(bKeys, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	verify(a, now.Add(time.Second), ErrInvalidToken)
	verify(b, now.Add(time.Second), nil)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := v.Verify(ctx, b, now.Add(time.Second)); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled verification = %v", err)
	}
}

func TestConcurrentRefreshKeepsNewestGeneration(t *testing.T) {
	const n = 8
	key := newRSA(t)
	now := testTime()
	v := startVerifier(t, testConfig())
	var wg sync.WaitGroup
	for i := range n {
		keys := encodeKeys(t, keyFor(fmt.Sprint(i), key))
		wg.Go(func() {
			err := v.ReplaceJWKS(keys, now.Add(time.Duration(i)*time.Second))
			if err != nil && (i == n-1 || !errors.Is(err, ErrInvalidKeySet)) {
				t.Errorf("replace %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	raw := signToken(t, jose.RS256, key, fmt.Sprint(n-1), accessClaims())
	if _, err := v.Verify(t.Context(), raw, now.Add(n*time.Second)); err != nil {
		t.Fatalf("verify using newest snapshot: %v", err)
	}
}
