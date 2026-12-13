package dynamo

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/platform/protectedruntime"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

func TestAWSEmulatorProtectedRESTSend(t *testing.T) {
	if os.Getenv(localfixture.AWSEmulatorDirEnv) == "" || os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires an owned AWS Emulator integration run")
	}
	cognito := ownedEmulatorAccessToken(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	authorityTable := localfixture.Table(t, ctx, client)
	directoryTable := localfixture.Table(t, ctx, client)
	messageTable := localfixture.Table(t, ctx, client)
	tenant, _ := channel.ParseTenantID("protected-tenant")
	world, _ := channel.ParseWorldID("protected-world")
	room, _ := channel.ParseChannelID("protected-room")
	route, _ := channel.NewWorldChannelKey(tenant, world, room)
	account, _ := identity.ParseUserID("protected-account")
	character, _ := message.ParseID("protected-character")
	issuer, _ := message.ParseID("protected-session-issuer")
	audience, _ := message.ParseID("protected-session-audience")
	actor := identity.ProtectedActor{Tenant: tenant, Account: account, Character: character, World: world, Generation: 1, Revision: 1}
	seedActor := func(who identity.ProtectedActor) {
		t.Helper()
		key := protectedBindingKey(who.Tenant, who.Account)
		row := protectedActorItem(who)
		row["pk"], row["sk"], row["schema"] = key["pk"], key["sk"], protectedS(bindingSchema)
		row["active"], row["valid_ns"] = &types.AttributeValueMemberBOOL{Value: true}, protectedInt(time.Now().Add(time.Minute).UnixNano())
		if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &authorityTable, Item: row}); err != nil {
			t.Fatal("could not seed the owned account binding")
		}
	}
	seedActor(actor)
	external := identity.IssuerSubject{Issuer: cognito.identity.Issuer, Subject: cognito.identity.Subject}
	directoryKey := cognitoBindingKey(external)
	directoryRow := map[string]types.AttributeValue{
		"pk": directoryKey["pk"], "sk": directoryKey["sk"], "schema": protectedS(cognitoBindingSchema),
		"issuer": protectedS(external.Issuer), "subject": protectedS(external.Subject), "tenant": protectedS(tenant.String()),
		"account": protectedS(account.String()), "active": &types.AttributeValueMemberBOOL{Value: true}, "valid_ns": protectedInt(time.Now().Add(time.Minute).UnixNano()),
	}
	if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &directoryTable, Item: directoryRow}); err != nil {
		t.Fatal("could not seed the owned identity directory")
	}
	directory, err := NewCognitoBindingResolver(CognitoBindingConfig{
		Issuer: external.Issuer, Tenant: tenant, Table: directoryTable, Timeout: time.Second,
	}, client)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := NewSessionAuthority(authorityTable, client)
	if err != nil {
		t.Fatal(err)
	}
	repo, err := NewRepository(client, messageTable)
	if err != nil {
		t.Fatal(err)
	}
	appender, err := NewProtectedWorldAppender(repo, authorityTable)
	if err != nil {
		t.Fatal(err)
	}
	var allowed atomic.Bool
	allowed.Store(true)
	cert, trust := ownedProtectedTLS(t)
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hostCtx, stopHost := context.WithCancel(ctx)
	defer stopHost()
	host, err := protectedruntime.Start(hostCtx, listener, protectedruntime.Config{
		Accounts: durableProtectedAccountFixture{cognito.verifier, directory}, Sessions: authority,
		Session: identity.SessionConfig{Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: 30 * time.Second, Timeout: time.Second},
		// Subscription permission alone must never authorize a send.
		// 仅凭订阅权限绝不能获得发送资格。
		Authorize:   func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error { return nil },
		Certificate: cert, Exchange: 2 * time.Second, ReadHeader: time.Second, ReadRequest: 2 * time.Second,
		Write: 4 * time.Second, Idle: 3 * time.Second, Drain: 2 * time.Second,
		WorldSend: &protectedruntime.WorldSendConfig{
			Authorize: func(_ context.Context, subject identity.ProtectedActor, requested channel.WorldChannelKey) error {
				if !allowed.Load() || subject != actor || requested != route {
					return send.ErrDenied
				}
				return nil
			},
			Append: appender, Timeout: 3 * time.Second,
			Settings: send.Config{Now: time.Now, Timeout: 2 * time.Second, NewID: func(context.Context) (message.ID, error) {
				return message.ParseID("m-" + rand.Text())
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopHost()
		if err := host.Wait(); err != nil {
			t.Error(err)
		}
	})
	address := host.Addr().String()
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: trust, MinVersion: tls.VersionTLS13},
		DialContext: func(ctx context.Context, network, target string) (net.Conn, error) {
			if network != "tcp" || target != address {
				return nil, errors.New("refused a non-owned integration endpoint")
			}
			return (&net.Dialer{}).DialContext(ctx, "tcp4", address)
		},
	}
	t.Cleanup(transport.CloseIdleConnections)
	web := &http.Client{Transport: transport, Timeout: 4 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	post := func(path, bearer, key, body string, expected int) []byte {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+address+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+bearer)
		request.Header.Set("Content-Type", "application/json")
		if key != "" {
			request.Header.Set("Idempotency-Key", key)
		}
		resp, err := web.Do(request)
		if err != nil {
			t.Fatal("owned HTTPS request failed", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != expected || resp.Header.Get("Cache-Control") != "private, no-store" {
			t.Fatalf("unexpected protected HTTPS status: got %d want %d", resp.StatusCode, expected)
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if err != nil {
			t.Fatal("could not read protected HTTPS response")
		}
		return data
	}
	var issued struct {
		Token string `json:"sessionToken"`
	}
	if err := json.Unmarshal(post(httpapi.ProtectedExchangePath, cognito.token, "", `{"characterId":"protected-character"}`, http.StatusCreated), &issued); err != nil || issued.Token == "" {
		t.Fatal("the Cognito-to-protected-session exchange did not issue a bearer")
	}
	prefix := "/v1/tenants/protected-tenant/worlds/protected-world/channels/"
	path := prefix + "protected-room/messages"
	const payload = `{"body":"first signed World message"}`
	const key = "rest-protected-key"
	post(path, cognito.token, key, payload, http.StatusUnauthorized)
	post(prefix+"not-allowed/messages", issued.Token, key, payload, http.StatusForbidden)
	accepted := post(path, issued.Token, key, payload, http.StatusAccepted)
	var receipt struct {
		ID         string   `json:"messageId"`
		Milestones []string `json:"milestones"`
	}
	if err := json.Unmarshal(accepted, &receipt); err != nil || receipt.ID == "" || len(receipt.Milestones) != 1 || receipt.Milestones[0] != "DELIVERY_MILESTONE_ACCEPTED" ||
		string(post(path, issued.Token, key, payload, http.StatusAccepted)) != string(accepted) {
		t.Fatal("protected REST did not return only the exact stable accepted receipt")
	}
	allowed.Store(false)
	denied := post(path, issued.Token, key, payload, http.StatusForbidden)
	if strings.Contains(string(denied), receipt.ID) {
		t.Fatal("revoked send policy disclosed the old receipt")
	}
	allowed.Store(true)
	next := actor
	next.Generation++
	next.Revision++
	seedActor(next)
	stale := post(path, issued.Token, key, payload, http.StatusUnauthorized)
	if strings.Contains(string(stale), receipt.ID) {
		t.Fatal("revoked application session disclosed the old receipt")
	}
	t.Log("Cognito PKCE identity exchanged to an opaque session and used the fenced REST send policy")
}
