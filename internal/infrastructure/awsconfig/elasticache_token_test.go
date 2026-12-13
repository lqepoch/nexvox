package awsconfig

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

func TestElastiCacheTokenBoundsAndIdentity(t *testing.T) {
	const group, user, region = "owned-cache", "owned-chat", "us-east-1"
	fixed := time.Date(2026, 12, 13, 4, 34, 0, 0, time.UTC)
	for _, tc := range []struct {
		name     string
		upstream time.Duration
		seconds  int
	}{{"service ceiling", 20 * time.Minute, 900}, {"source lease", 8 * time.Minute, 465}, {"too short", 30 * time.Second, 0}, {"already expired", -time.Second, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			creds := aws.Credentials{AccessKeyID: "OWNEDSYNTHETICKEYID", SecretAccessKey: "isolated-fixture-only", SessionToken: "owned-session-synthetic", CanExpire: true, Expires: fixed.Add(tc.upstream)}
			p, err := NewElastiCachePresigner(ElastiCacheScope{group, user, region}, aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) { return creds, nil }), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			p.now = func() time.Time { return fixed }
			token, err := p.Token(t.Context())
			if tc.seconds == 0 {
				if !errors.Is(err, ErrElastiCacheToken) || token != (ElastiCacheToken{}) {
					t.Fatal("invalid source lease returned material")
				}
				return
			}
			if err != nil || token.Username != user || !token.ExpiresAt.Equal(fixed.Add(time.Duration(tc.seconds)*time.Second)) ||
				!token.RefreshAfter.After(fixed) || !token.RefreshAfter.Before(token.ExpiresAt) {
				t.Fatal("signed lease missing, expired or incorrectly bounded")
			}
			u, err := url.Parse("http://" + token.Password())
			if err != nil || u.Host != group || u.Path != "/" {
				t.Fatal("signed wrong resource")
			}
			args := u.Query()
			signature, err := hex.DecodeString(args.Get("X-Amz-Signature"))
			if err != nil || len(signature) != 32 || args.Get("User") != user || args.Get("Action") != "connect" || args.Get("X-Amz-Expires") != strconv.Itoa(tc.seconds) ||
				args.Get("X-Amz-Date") != "20261213T043400Z" || args.Get("X-Amz-SignedHeaders") != "host" || args.Get("X-Amz-Security-Token") != creds.SessionToken ||
				args.Get("X-Amz-Credential") != creds.AccessKeyID+"/20261213/"+region+"/elasticache/aws4_request" {
				t.Fatal("scope or lease not bound to canonical signed request")
			}
		})
	}
}

func TestElastiCacheTokenRejectsUntrustedShapeAndCanceledSource(t *testing.T) {
	var reads int
	provider := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		reads++
		return aws.Credentials{}, errors.New("private provider error")
	})
	for _, scope := range []ElastiCacheScope{{"http://not-a-resource", "owned-user", "us-east-1"}, {"owned-safe", "owned-user?spoof", "us-east-1"}, {"owned-safe", "owned-user", "us-gov-east-1"}} {
		if p, err := NewElastiCachePresigner(scope, provider, time.Second); p != nil || !errors.Is(err, ErrElastiCacheToken) {
			t.Fatal("invalid scope admitted")
		}
	}
	p, err := NewElastiCachePresigner(ElastiCacheScope{"owned-safe", "owned-user", "us-east-1"}, provider, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if token, err := p.Token(ctx); !errors.Is(err, ErrElastiCacheToken) || token != (ElastiCacheToken{}) || reads != 0 {
		t.Fatal("canceled caller reached provider")
	}
	if token, err := p.Token(t.Context()); err != ErrElastiCacheToken || token != (ElastiCacheToken{}) || reads != 1 {
		t.Fatal("private provider error or failed token escaped")
	}
}

func TestElastiCacheTokenRejectsRollbackAndNeverFormatsPassword(t *testing.T) {
	fixed := time.Date(2026, 12, 13, 4, 34, 0, 0, time.UTC)
	creds := aws.Credentials{AccessKeyID: "OWNEDSYNTHETICKEYID", SecretAccessKey: "isolated-fixture-only", SessionToken: "owned-session-synthetic", CanExpire: true}
	p, err := NewElastiCachePresigner(ElastiCacheScope{"owned-cache", "owned-chat", "us-east-1"}, aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) { return creds, nil }), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	p.now = func() time.Time { return fixed }
	if token, err := p.Token(t.Context()); err != ErrElastiCacheToken || token != (ElastiCacheToken{}) {
		t.Fatal("undated source signed a token")
	}
	creds.Expires = fixed.Add(time.Hour)
	var reads int
	p.now = func() time.Time {
		reads++
		if reads > 1 {
			return fixed.Add(-time.Second)
		}
		return fixed
	}
	if token, err := p.Token(t.Context()); err != ErrElastiCacheToken || token != (ElastiCacheToken{}) {
		t.Fatal("clock rollback released signed material")
	}
	p.now = func() time.Time { return fixed }
	token, err := p.Token(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	rendered := fmt.Sprintf("%v %+v %#v", token, token, token)
	jsonValue, err := json.Marshal(token)
	if err != nil || strings.Contains(rendered, token.Password()) || strings.Contains(string(jsonValue), token.Password()) {
		t.Fatal("routine formatting exposed signed material")
	}
}
