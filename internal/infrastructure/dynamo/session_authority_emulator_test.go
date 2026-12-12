package dynamo

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	jose "github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/dispatch"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/localchat"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/service/authorization"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

const protectedFixtureIssuer = "https://cognito-idp.us-east-1.amazonaws.com/us-east-1_Example"
const protectedFixtureSubject = "authority-bound-subject"

type durableProtectedAccountFixture struct {
	verifier *cognito.Verifier
	resolver identity.Resolver
}

func (f durableProtectedAccountFixture) Authenticate(ctx context.Context, credential string) (identity.Authenticated, error) {
	external, err := f.verifier.Verify(ctx, credential, time.Now())
	if err != nil {
		return identity.Authenticated{}, identity.ErrUnauthenticated
	}
	binding, err := f.resolver.ResolveBinding(ctx, identity.IssuerSubject{Issuer: external.Issuer, Subject: external.Subject})
	if errors.Is(err, identity.ErrNoBinding) {
		return identity.Authenticated{}, identity.ErrUnauthenticated
	}
	if err != nil {
		return identity.Authenticated{}, identity.ErrUnavailable
	}
	expiry := external.ExpiresAt
	if binding.ValidUntil.Before(expiry) {
		expiry = binding.ValidUntil
	}
	return identity.Authenticated{Tenant: binding.Tenant, User: binding.User, ExpiresAt: expiry}, nil
}

type protectedAccountFixture struct {
	verifier *cognito.Verifier
	tenant   channel.TenantID
	account  identity.UserID
}

func (f protectedAccountFixture) Authenticate(ctx context.Context, credential string) (identity.Authenticated, error) {
	got, err := f.verifier.Verify(ctx, credential, time.Now())
	if err != nil || got.Subject != protectedFixtureSubject {
		return identity.Authenticated{}, identity.ErrUnauthenticated
	}
	return identity.Authenticated{Tenant: f.tenant, User: f.account, ExpiresAt: got.ExpiresAt}, nil
}

type protectedWriteBarrier struct {
	*dynamodb.Client
	before     func(context.Context) error
	beforeRead func(context.Context) error
	item       map[string]types.AttributeValue
}

func (b *protectedWriteBarrier) TransactWriteItems(ctx context.Context, input *dynamodb.TransactWriteItemsInput, opt ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	b.item = input.TransactItems[1].Put.Item
	if b.before != nil {
		if err := b.before(ctx); err != nil {
			return nil, err
		}
	}
	return b.Client.TransactWriteItems(ctx, input, opt...)
}

func (b *protectedWriteBarrier) TransactGetItems(ctx context.Context, input *dynamodb.TransactGetItemsInput, opt ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error) {
	if b.beforeRead != nil {
		if err := b.beforeRead(ctx); err != nil {
			return nil, err
		}
	}
	return b.Client.TransactGetItems(ctx, input, opt...)
}

func signedProtectedCredential(t *testing.T) (*cognito.Verifier, string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, (&jose.SignerOptions{}).WithHeader("kid", "fixture-key"))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	credential, err := jwt.Signed(signer).Claims(map[string]any{
		"iss": protectedFixtureIssuer, "sub": protectedFixtureSubject, "token_use": "access", "client_id": "fixture-app",
		"scope": "game/chat", "iat": now.Unix(), "exp": now.Add(time.Minute).Unix(),
		"tenant": "ignored-claim", "character": "ignored-claim",
	}).Serialize()
	if err != nil {
		t.Fatal(err)
	}
	keys, err := json.Marshal(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "fixture-key", Algorithm: "RS256", Use: "sig"}}})
	if err != nil {
		t.Fatal(err)
	}
	v, err := cognito.New(cognito.Config{Issuer: protectedFixtureIssuer, ClientID: "fixture-app",
		RequiredScopes: []string{"game/chat"}, MaxKeyAge: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if err := v.ReplaceJWKS(keys, now); err != nil {
		t.Fatal(err)
	}
	return v, credential
}

func TestDynamoDBLocalProtectedSessionAuthorityThroughREST(t *testing.T) {
	if os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires dedicated pinned DynamoDB Local fixture")
	}
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	table := localfixture.Table(t, ctx, client)
	tenant, _ := channel.ParseTenantID("authority-tenant")
	world, _ := channel.ParseWorldID("authority-world")
	account, _ := identity.ParseUserID("authority-account")
	character, _ := message.ParseID("authority-character")
	wrongChar, _ := message.ParseID("unowned-character")
	issuer, _ := message.ParseID("nexvox-fixture")
	audience, _ := message.ParseID("nexvox-chat-fixture")
	bound := identity.ProtectedActor{Tenant: tenant, Account: account, Character: character, World: world, Generation: 1, Revision: 1}
	bindingKey := protectedBindingKey(tenant, account)
	validUntil := time.Now().Add(time.Minute)
	seed := func(ctx context.Context) error {
		item := protectedActorItem(bound)
		item["pk"], item["sk"], item["schema"] = bindingKey["pk"], bindingKey["sk"], protectedS(bindingSchema)
		item["active"], item["valid_ns"] = &types.AttributeValueMemberBOOL{Value: true}, protectedInt(validUntil.UnixNano())
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: item})
		return err
	}
	if err := seed(ctx); err != nil {
		t.Fatal(err)
	}
	barrier := &protectedWriteBarrier{Client: client}
	authority, err := NewSessionAuthority(table, barrier)
	if err != nil {
		t.Fatal(err)
	}
	verifier, signed := signedProtectedCredential(t)
	directory := localfixture.Table(t, ctx, client)
	resolver, err := NewCognitoBindingResolver(CognitoBindingConfig{
		Issuer: protectedFixtureIssuer, Tenant: tenant, Table: directory, Timeout: time.Second,
	}, client)
	if err != nil {
		t.Fatal(err)
	}
	app, err := identity.NewProtectedSessions(durableProtectedAccountFixture{verifier, resolver}, authority, identity.SessionConfig{
		Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: 25 * time.Second, Timeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Provision the directory pair independently of the supplied signed credential.
	// 目录键对独立于传入的已签名凭据进行配置。
	externalKey := identity.IssuerSubject{Issuer: protectedFixtureIssuer, Subject: protectedFixtureSubject}
	seedDirectory := func(who identity.IssuerSubject, owns channel.TenantID, active bool, until time.Time) {
		t.Helper()
		key := cognitoBindingKey(who)
		row := map[string]types.AttributeValue{
			"pk": key["pk"], "sk": key["sk"], "schema": protectedS(cognitoBindingSchema),
			"issuer": protectedS(who.Issuer), "subject": protectedS(who.Subject), "tenant": protectedS(owns.String()),
			"account": protectedS(account.String()), "active": &types.AttributeValueMemberBOOL{Value: active},
			"valid_ns": protectedInt(until.UnixNano()),
		}
		if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(directory), Item: row}); err != nil {
			t.Fatal("failed to provision owned directory fixture")
		}
	}
	assertUnissued := func(want error) {
		t.Helper()
		token, expiry, err := app.Exchange(ctx, signed, character)
		if !errors.Is(err, want) || token.Reveal() != "" || !expiry.IsZero() || barrier.item != nil {
			t.Fatal("denied directory authority reached a session transaction or returned a credential")
		}
	}
	assertUnissued(identity.ErrUnauthenticated)
	wrongSubject := externalKey
	wrongSubject.Subject = "different-known-subject"
	seedDirectory(wrongSubject, tenant, true, validUntil)
	assertUnissued(identity.ErrUnauthenticated)
	foreignTenant, _ := channel.ParseTenantID("foreign-tenant")
	seedDirectory(externalKey, foreignTenant, true, validUntil)
	assertUnissued(identity.ErrUnavailable)
	seedDirectory(externalKey, tenant, true, time.Now().Add(-time.Second))
	assertUnissued(identity.ErrUnauthenticated)
	seedDirectory(externalKey, tenant, false, validUntil)
	assertUnissued(identity.ErrUnauthenticated)
	seedDirectory(externalKey, tenant, true, validUntil)
	if token, _, err := app.Exchange(ctx, signed, wrongChar); !errors.Is(err, identity.ErrUnauthenticated) || token.Reveal() != "" || barrier.item != nil {
		t.Fatal("unowned character reached conditional issuance")
	}
	// Advance the authority after the issue caller's strong read, before the real transaction.
	// 在签发调用方完成强一致读取之后、真实事务之前推进权威版本。
	var barrierRan bool
	barrier.before = func(ctx context.Context) error {
		bound.Generation++
		bound.Revision++
		err := seed(ctx)
		barrierRan = err == nil
		return err
	}
	if token, expiry, err := app.Exchange(ctx, signed, character); !errors.Is(err, identity.ErrUnavailable) || token.Reveal() != "" || !expiry.IsZero() || !barrierRan {
		t.Fatal("changed authority did not fail the conditional issue")
	}
	rejected, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(table),
		ConsistentRead: aws.Bool(true), Key: map[string]types.AttributeValue{"pk": barrier.item["pk"], "sk": barrier.item["sk"]}})
	if err != nil || rejected == nil || len(rejected.Item) != 0 {
		t.Fatal("failed issuance left a session item")
	}
	barrier.before = nil
	bearer, expiry, err := app.Exchange(ctx, signed, character)
	if err != nil || bearer.Reveal() == "" || expiry.IsZero() {
		t.Fatal("exact provisioned character did not exchange successfully")
	}
	if active, err := app.Validate(ctx, bearer.Reveal()); err != nil || active.Actor != bound || !active.ExpiresAt.Equal(expiry) {
		t.Fatal("coherent authority reread did not validate the issued session")
	}
	if len(barrier.item) != 13 {
		t.Fatal("unexpected issued session storage shape")
	}
	for _, v := range barrier.item {
		if txt := protectedText(v); txt != "" && (txt == bearer.Reveal() || txt == signed) {
			t.Fatal("plaintext credential reached persistence")
		}
	}
	// The test can independently advance generation after session discovery and before the paired reread.
	// 测试可在发现会话后、成对重读前独立推进代际。
	var rotateOnRead, readBarrierRan atomic.Bool
	barrier.beforeRead = func(ctx context.Context) error {
		if !rotateOnRead.CompareAndSwap(true, false) {
			return nil
		}
		bound.Generation++
		err := seed(ctx)
		readBarrierRan.Store(err == nil)
		return err
	}
	routeChannel, _ := channel.ParseChannelID("authority-room")
	exactRoute, _ := channel.NewWorldChannelKey(tenant, world, routeChannel)
	acceptID, _ := message.ParseID("authority-message")
	wanted := send.VerifiedActor{Tenant: tenant, Subject: character.String()}
	chat, err := localchat.New(localchat.Config{
		Verify: func(ctx context.Context, raw string) (localchat.Identity, error) {
			active, err := app.Validate(ctx, raw)
			if errors.Is(err, identity.ErrUnauthenticated) {
				return localchat.Identity{}, httpapi.ErrUnauthenticated
			}
			if err != nil || active.Actor.World != world {
				return localchat.Identity{}, httpapi.ErrUnavailable
			}
			return localchat.Identity{Actor: send.VerifiedActor{Tenant: active.Actor.Tenant, Subject: active.Actor.Character.String()},
				ExpiresAt: active.ExpiresAt}, nil
		},
		Check: func(_ context.Context, got send.VerifiedActor, route channel.WorldChannelKey, action authorization.Action) error {
			if got != wanted || route != exactRoute || action != authorization.Publish {
				return send.ErrDenied
			}
			return nil
		},
		Memory: memory.Config{MaxRecords: 3, MaxAttempts: 1, Now: time.Now},
		Send:   send.Config{Timeout: time.Second, Now: time.Now, NewID: func(context.Context) (message.ID, error) { return acceptID, nil }},
		Dispatch: dispatch.Config{Tenant: tenant, WorkerID: "local-fixture", BatchSize: 1, Lease: time.Second,
			PublishTimeout: 100 * time.Millisecond, RetryDelay: 100 * time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := chat.Close(stop); err != nil {
			t.Error(err)
		}
	})
	mux := http.NewServeMux()
	mux.Handle("POST "+httpapi.SendMessagePath, chat.SendHandler())
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	httpClient := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{}}
	t.Cleanup(httpClient.CloseIdleConnections)
	post := func(raw string, want int) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+
			"/v1/tenants/authority-tenant/worlds/authority-world/channels/authority-room/messages", strings.NewReader(`{"body":"synthetic"}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+raw)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "authority-fixture")
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body struct {
			MessageID string   `json:"messageId"`
			Steps     []string `json:"milestones"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || resp.StatusCode != want {
			t.Fatalf("unexpected REST decision %d (wanted %d)", resp.StatusCode, want)
		}
		if want == http.StatusAccepted && (body.MessageID != acceptID.String() || len(body.Steps) != 1 || body.Steps[0] != "DELIVERY_MILESTONE_ACCEPTED") {
			t.Fatal("wrong accepted evidence")
		}
		if want != http.StatusAccepted && (body.MessageID != "" || len(body.Steps) != 0) {
			t.Fatal("denial disclosed an earlier receipt")
		}
	}
	post(signed, http.StatusUnauthorized)
	post(bearer.Reveal(), http.StatusAccepted)
	rotateOnRead.Store(true)
	post(bearer.Reveal(), http.StatusUnauthorized)
	if !readBarrierRan.Load() {
		t.Fatal("paired reread did not witness generation cutover")
	}
}
