package dynamo

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
	"github.com/lqepoch/nexvox/internal/platform/protectedruntime"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

type interceptedPrivateSend struct {
	SessionAuthorityClient
	before            func(context.Context)
	loseResult        bool
	inspect           func(*dynamodb.TransactWriteItemsInput)
	beforeHistoryBody func(context.Context)
	afterRouteRead    func(context.Context)
	countReads        *int
}

func (w *interceptedPrivateSend) TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	if snapshot := w.inspect; snapshot != nil {
		w.inspect = nil
		snapshot(in)
	}
	if run := w.before; run != nil {
		w.before = nil
		run(ctx)
	}
	out, err := w.SessionAuthorityClient.TransactWriteItems(ctx, in, opts...)
	if w.loseResult && err == nil && out != nil {
		w.loseResult = false
		wait := time.NewTimer(1100 * time.Millisecond)
		defer wait.Stop()
		select {
		case <-ctx.Done():
		case <-wait.C:
		}
		return nil, errors.New("owned test withheld the confirmed response")
	}
	return out, err
}

func (w *interceptedPrivateSend) TransactGetItems(ctx context.Context, in *dynamodb.TransactGetItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error) {
	if w.countReads != nil {
		*w.countReads++
	}
	if run := w.beforeHistoryBody; run != nil {
		for _, item := range in.TransactItems {
			if item.Get != nil && getString(item.Get.Key, "sk") == "MESSAGE" {
				w.beforeHistoryBody = nil
				run(ctx)
				break
			}
		}
	}
	out, err := w.SessionAuthorityClient.TransactGetItems(ctx, in, opts...)
	if run := w.afterRouteRead; run != nil && len(in.TransactItems) == 6 && err == nil {
		for _, item := range in.TransactItems {
			if item.Get != nil && strings.HasPrefix(getString(item.Get.Key, "pk"), "private-peer-alias#") {
				w.afterRouteRead = nil
				run(ctx)
				break
			}
		}
	}
	return out, err
}

func TestAWSEmulatorPrivateSendFencedAcceptance(t *testing.T) {
	if os.Getenv(localfixture.AWSEmulatorDirEnv) == "" || os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires the signed owned AWS Emulator")
	}
	credential := ownedEmulatorAccessToken(t)
	ctx, cancel := context.WithTimeout(t.Context(), 22*time.Second)
	defer cancel()
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	authorityTable, directoryTable, messageTable := localfixture.Table(t, ctx, client), localfixture.Table(t, ctx, client), localfixture.Table(t, ctx, client)
	w := &interceptedPrivateSend{SessionAuthorityClient: client}
	authority, err := NewSessionAuthority(authorityTable, w)
	if err != nil {
		t.Fatal(err)
	}
	tenant, _ := channel.ParseTenantID("dm-command")
	writer, _ := message.ParseID("owned-dm-writer")
	sender, err := NewPrivateSend(authority, messageTable, tenant, writer, 1)
	if err != nil {
		t.Fatal(err)
	}
	world, _ := channel.ParseWorldID("dm-world")
	alice, _ := channel.NewPrivateParticipant(tenant, "alice")
	bob, _ := channel.NewPrivateParticipant(tenant, "bob")
	pair, _ := channel.NewPrivatePair(alice, bob)
	actor := func(account, character string) identity.ProtectedActor {
		t.Helper()
		a, _ := identity.ParseUserID(account)
		c, _ := message.ParseID(character)
		return identity.ProtectedActor{Tenant: tenant, Account: a, Character: c, World: world, Generation: 1, Revision: 1}
	}
	aliceActor := actor("alice", "alice-character")
	peerRef, _ := privatepolicy.ParsePeerReference("bob-reference")
	peerIncarnation, _ := message.ParseID("bob-incarnation")
	actorIncarnation, _ := message.ParseID("alice-incarnation")
	expires := time.Now().Add(time.Minute)
	put := func(call context.Context, table string, row map[string]types.AttributeValue) {
		t.Helper()
		if _, err := client.PutItem(call, &dynamodb.PutItemInput{TableName: &table, Item: row}); err != nil {
			t.Fatal(err)
		}
	}
	setWriter := func(call context.Context, epoch uint64, enabled bool) {
		row := privateSendWriterKey(tenant, writer)
		row["schema"], row["tenant"], row["writer"] = str(privateSendWriterSchema), str(tenant.String()), str(writer.String())
		row["epoch"], row["enabled"] = protectedUint(epoch), &types.AttributeValueMemberBOOL{Value: enabled}
		put(call, authorityTable, row)
	}
	setWriter(ctx, 1, true)
	seedActor := func(call context.Context, value identity.ProtectedActor) {
		row := protectedActorItem(value)
		key := protectedBindingKey(tenant, value.Account)
		row["pk"], row["sk"], row["schema"], row["active"], row["valid_ns"] = key["pk"], key["sk"], str(bindingSchema), &types.AttributeValueMemberBOOL{Value: true}, protectedInt(expires.UnixNano())
		put(call, authorityTable, row)
	}
	seedActor(ctx, aliceActor)
	setPeerAccount := func(call context.Context, epoch uint64, active bool) {
		row := privatePeerAccountKey(bob)
		row["schema"], row["tenant"], row["account"], row["incarnation"] = str(privatePeerAccountSchema), str(tenant.String()), str(bob.Account()), str(peerIncarnation.String())
		row["revision"], row["active"] = protectedUint(epoch), &types.AttributeValueMemberBOOL{Value: active}
		put(call, authorityTable, row)
	}
	setPeerAlias := func(call context.Context, epoch uint64, account string) {
		row := privatePeerAliasKey(tenant, peerRef)
		row["schema"], row["tenant"], row["reference"], row["account"], row["incarnation"] = str(privatePeerAliasSchema), str(tenant.String()), str(peerRef.String()), str(account), str(peerIncarnation.String())
		row["revision"], row["active"] = protectedUint(epoch), &types.AttributeValueMemberBOOL{Value: true}
		put(call, authorityTable, row)
	}
	actorAccount := privatePeerAccountKey(alice)
	actorAccount["schema"], actorAccount["tenant"], actorAccount["account"], actorAccount["incarnation"] = str(privatePeerAccountSchema), str(tenant.String()), str(alice.Account()), str(actorIncarnation.String())
	actorAccount["revision"], actorAccount["active"] = protectedUint(1), &types.AttributeValueMemberBOOL{Value: true}
	put(ctx, authorityTable, actorAccount)
	setPeerAccount(ctx, 1, true)
	setPeerAlias(ctx, 1, bob.Account())
	external := identity.IssuerSubject{Issuer: credential.identity.Issuer, Subject: credential.identity.Subject}
	dir := cognitoBindingKey(external)
	dir["schema"], dir["issuer"], dir["subject"], dir["tenant"], dir["account"] = str(cognitoBindingSchema), str(external.Issuer), str(external.Subject), str(tenant.String()), str(alice.Account())
	dir["active"], dir["valid_ns"] = &types.AttributeValueMemberBOOL{Value: true}, protectedInt(expires.UnixNano())
	put(ctx, directoryTable, dir)
	directory, err := NewCognitoBindingResolver(CognitoBindingConfig{Issuer: external.Issuer, Tenant: tenant, Table: directoryTable, Timeout: time.Second}, client)
	if err != nil {
		t.Fatal(err)
	}
	issuer, _ := message.ParseID("dm-issuer")
	audience, _ := message.ParseID("dm-audience")
	sessions, err := identity.NewProtectedSessions(durableProtectedAccountFixture{credential.verifier, directory}, authority, identity.SessionConfig{
		Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: 30 * time.Second, Timeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	token, _, err := sessions.Exchange(ctx, credential.token, aliceActor.Character)
	if err != nil {
		t.Fatal(err)
	}
	reference, err := sessions.Bind(ctx, token.Reveal())
	if err != nil {
		t.Fatal(err)
	}
	legacyReference := reference
	directoryTag, err := privateCognitoTag(external)
	if err != nil {
		t.Fatal(err)
	}
	setSenderDirectory := func(call context.Context, revision uint64) {
		row := privateSenderDirectoryKey(tenant, directoryTag)
		row["schema"], row["tenant"], row["directory_tag"], row["account"], row["incarnation"] = str(privateSenderDirectorySchema), str(tenant.String()), str(directoryTag.String()), str(alice.Account()), str(actorIncarnation.String())
		row["revision"], row["active"] = protectedUint(revision), &types.AttributeValueMemberBOOL{Value: true}
		put(call, authorityTable, row)
	}
	setSenderDirectory(ctx, 1)
	v2Directory, err := NewPrivateCognitoDirectory(authority, external.Issuer, tenant)
	if err != nil {
		t.Fatal(err)
	}
	v2Accounts, err := identity.StartCognitoLocal(ctx, identity.Config{
		Cognito: cognito.Config{Issuer: external.Issuer, ClientID: credential.clientID, RequiredScopes: []string{testCognitoScope}, MaxKeyAge: time.Minute},
		Tenant:  tenant, Resolver: v2Directory, RefreshInterval: 20 * time.Second,
		RefreshTimeout: time.Second, BindingTimeout: time.Second, MaxBindingAge: 30 * time.Second,
	}, credential.emulator)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop, done := context.WithTimeout(context.Background(), time.Second)
		defer done()
		if err := v2Accounts.Close(stop); err != nil {
			t.Error(err)
		}
	})
	v2Sessions, err := identity.NewPrivateAnchorSessions(v2Accounts, authority, identity.SessionConfig{
		Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: 30 * time.Second, Timeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	mint := func() {
		t.Helper()
		token, _, err := v2Sessions.Exchange(ctx, credential.token, aliceActor.Character)
		if err != nil {
			t.Fatal(err)
		}
		reference, err = v2Sessions.Bind(ctx, token.Reveal())
		if err != nil {
			t.Fatal(err)
		}
	}
	scope := privatemessage.Scope{Actor: alice, Peer: bob, Pair: pair}
	setSendGrant := func(call context.Context, revision uint64, senderInc, recipientInc string) {
		t.Helper()
		row := privateSendGrantKey(scope)
		row["schema"], row["tenant"], row["sender"], row["recipient"] = str(privateSendGrantSchema), str(tenant.String()), str(alice.Account()), str(bob.Account())
		row["sender_incarnation"], row["recipient_incarnation"] = str(senderInc), str(recipientInc)
		row["revision"], row["allowed"] = protectedUint(revision), &types.AttributeValueMemberBOOL{Value: true}
		put(call, authorityTable, row)
	}
	legacyGrant := privateSendGrantKey(scope)
	legacyGrant["sk"], legacyGrant["schema"], legacyGrant["tenant"] = str("v1"), str("nexvox-private-send-grant-v1"), str(tenant.String())
	legacyGrant["sender"], legacyGrant["recipient"] = str(alice.Account()), str(bob.Account())
	legacyGrant["revision"], legacyGrant["allowed"] = protectedUint(1), &types.AttributeValueMemberBOOL{Value: true}
	put(ctx, authorityTable, legacyGrant)
	setBlock := func(call context.Context, owner, peer channel.PrivateParticipant, revision uint64, blocked bool) {
		t.Helper()
		row := privateBlockKey(owner, peer)
		row["schema"], row["profile"], row["tenant"], row["owner"], row["peer"] = str(privateBlockSchema), str("explicit-block-only"), str(tenant.String()), str(owner.Account()), str(peer.Account())
		row["revision"], row["blocked"], row["timed_mute"] = protectedUint(revision), &types.AttributeValueMemberBOOL{Value: blocked}, &types.AttributeValueMemberBOOL{}
		put(call, authorityTable, row)
	}
	req := func(retry, body string) privatemessage.Request {
		key, _ := message.ParseID(retry)
		return privatemessage.Request{Scope: scope, RetryKey: key, Body: body}
	}
	count := func(want int32) {
		t.Helper()
		seen, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: &messageTable, ConsistentRead: aws.Bool(true)})
		if err != nil || seen == nil || seen.Count != want || len(seen.LastEvaluatedKey) != 0 {
			t.Fatalf("unexpected durable row count: wanted %d", want)
		}
		for _, row := range seen.Items {
			if getString(row, "schema") != privateSendMessageSchema {
				if _, exposed := row["body"]; exposed {
					t.Fatal("private body appeared outside the recipient-scoped message")
				}
			}
			if getString(row, "schema") != privateSendIntentSchema {
				continue
			}
			if _, err := message.ParseID(getString(row, "locator")); err != nil {
				t.Fatal("the pending intent lost its opaque conversation locator")
			}
			for _, attr := range []string{"sender_generation", "sender_binding_revision", "sender_directory_revision", "sender_account_revision",
				"recipient_account_revision", "recipient_alias_revision", "send_grant_revision", "writer_epoch", "first_block_revision", "second_block_revision"} {
				if protectedReadUint(row[attr]) == 0 {
					t.Fatal("the pending private intent lost its authorized revision witness")
				}
			}
		}

	}
	denied := func(r privatemessage.Request) {
		t.Helper()
		if got, err := sender.Send(ctx, reference, peerRef, r); !errors.Is(err, privatemessage.ErrDenied) || got.ID.String() != "" {
			t.Fatal("fenced request exposed an acceptance", err)
		}
	}
	setBlock(ctx, alice, bob, 1, false)
	request := req("same-retry", "durable private body")
	denied(request)
	count(0)
	setBlock(ctx, bob, alice, 1, false)
	denied(request)
	count(0)
	var abortedKeys []map[string]types.AttributeValue
	w.inspect = func(in *dynamodb.TransactWriteItemsInput) {
		for _, action := range in.TransactItems {
			if action.Put == nil {
				continue
			}
			item := action.Put.Item
			if schema := getString(item, "schema"); schema == issuedSchema || schema == privateSenderAnchorSchema {
				abortedKeys = append(abortedKeys, map[string]types.AttributeValue{"pk": item["pk"], "sk": item["sk"]})
			}
		}
	}
	w.before = func(call context.Context) { setSenderDirectory(call, 2) }
	if refused, _, err := v2Sessions.Exchange(ctx, credential.token, aliceActor.Character); err == nil || refused.Reveal() != "" || len(abortedKeys) != 2 {
		t.Fatal("a remapped subject issued a private session", err)
	}
	for _, key := range abortedKeys {
		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &authorityTable, Key: key, ConsistentRead: aws.Bool(true)})
		if err != nil || out == nil || len(out.Item) != 0 {
			t.Fatal("failed issuance left a partial session or anchor", err)
		}
	}
	mint()
	denied(request)
	count(0)
	setSendGrant(ctx, 2, "retired-sender", peerIncarnation.String())
	denied(request)
	count(0)
	setSendGrant(ctx, 3, actorIncarnation.String(), "retired-recipient")
	denied(request)
	count(0)
	setSendGrant(ctx, 4, actorIncarnation.String(), peerIncarnation.String())
	w.before = func(call context.Context) {
		setSendGrant(call, 4, actorIncarnation.String(), "retired-recipient")
	}
	if got, err := sender.Send(ctx, reference, peerRef, request); !errors.Is(err, privatemessage.ErrDenied) || got.ID.String() != "" || w.before != nil {
		t.Fatal("the write transaction did not deny a changed account grant", err)
	}
	count(0)
	setSendGrant(ctx, 5, actorIncarnation.String(), peerIncarnation.String())
	history, err := NewPrivateHistory(authority, messageTable, tenant)
	if err != nil {
		t.Fatal(err)
	}
	aliceRef, _ := privatepolicy.ParsePeerReference("alice-history-reference")
	aliceMember := PrivateRouteMember{Participant: alice, Reference: aliceRef, Incarnation: actorIncarnation}
	bobMember := PrivateRouteMember{Participant: bob, Reference: peerRef, Incarnation: peerIncarnation}
	fixed, err := NewFixedPrivateRoute(sender, history, aliceMember, bobMember)
	if err != nil {
		t.Fatal(err)
	}
	retired, _ := message.ParseID("retired-bob-profile")
	retiredMember := bobMember
	retiredMember.Incarnation = retired
	stale, err := NewFixedPrivateRoute(sender, history, aliceMember, retiredMember)
	if err != nil {
		t.Fatal(err)
	}
	if r, err := stale.Send(ctx, reference, peerRef, request.RetryKey, request.Body); !errors.Is(err, privatemessage.ErrDenied) || r.ID.String() != "" {
		t.Fatal("the fixed route did not require the configured lifecycle pins", err)
	}
	count(0)
	cert, roots := ownedProtectedTLS(t)
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hostLife, stopHost := context.WithCancel(ctx)
	defer stopHost()
	webAudience, _ := message.ParseID("world-only-audience")
	host, err := protectedruntime.Start(hostLife, listener, protectedruntime.Config{
		Accounts: v2Accounts, Sessions: authority,
		Session: identity.SessionConfig{Tenant: tenant, Issuer: issuer, Audience: webAudience, Lifetime: 30 * time.Second, Timeout: time.Second},
		Authorize: func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error {
			return identity.ErrUnauthenticated
		},
		Certificate: cert, Exchange: 2 * time.Second, ReadHeader: time.Second, ReadRequest: 2 * time.Second,
		Write: 4 * time.Second, Idle: 3 * time.Second, Drain: time.Second,
		PrivateTest: &protectedruntime.PrivateTestConfig{Sessions: v2Sessions, Timeout: 3 * time.Second, Operations: httpapi.PrivateTestOperations{
			Send: func(call context.Context, ref identity.SessionReference, input httpapi.PrivateTestRequest, retry message.ID, body string) (message.ID, error) {
				receipt, err := fixed.Send(call, ref, input.Peer, retry, body)
				return receipt.ID, err
			},
			Read: func(call context.Context, ref identity.SessionReference, input httpapi.PrivateTestRequest, limit int) ([]httpapi.PrivateTestMessage, error) {
				items, err := fixed.ReadRecent(call, ref, input.Peer, limit)

				if err != nil {
					return nil, err
				}
				out := make([]httpapi.PrivateTestMessage, 0, len(items))
				for _, item := range items {
					out = append(out, httpapi.PrivateTestMessage{ID: item.ID, Body: item.Body})
				}
				return out, nil
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		stopHost()
		if err := host.Wait(); err != nil {
			t.Error(err)
		}
	}()
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}
	defer transport.CloseIdleConnections()
	web := &http.Client{Transport: transport, Timeout: 4 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	post := func(path, token, payload string, want int, target any) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+host.Addr().String()+path, strings.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		res, err := web.Do(req)
		if err != nil {
			t.Fatal("the owned private HTTPS operation failed", err)
		}
		defer res.Body.Close()
		if res.StatusCode != want || res.Header.Get("Cache-Control") != "private, no-store" {
			t.Fatalf("unexpected private HTTPS status: got %d; want %d", res.StatusCode, want)
		}
		if target != nil && json.NewDecoder(res.Body).Decode(target) != nil {
			t.Fatal("invalid private HTTPS response")
		}
	}
	exchange := func(path, token, character string) string {
		t.Helper()
		var response struct {
			Token string `json:"sessionToken"`
		}
		post(path, token, `{"characterId":"`+character+`"}`, http.StatusCreated, &response)
		if response.Token == "" {
			t.Fatal("the owned profile issued no opaque session")
		}
		return response.Token
	}
	wireAlice := exchange(httpapi.PrivateTestExchangePath, credential.token, aliceActor.Character.String())
	wireWorld := exchange(httpapi.ProtectedExchangePath, credential.token, aliceActor.Character.String())
	wirePayload := `{"peer":"bob-reference","retryKey":"same-retry","body":"durable private body"}`
	post(httpapi.PrivateTestSendPath, wireWorld, wirePayload, http.StatusUnauthorized, nil)
	post(httpapi.PrivateTestSendPath, wireAlice, `{"peer":"alice-history-reference","retryKey":"wrong-peer","body":"not accepted"}`, http.StatusNotFound, nil)
	post(httpapi.PrivateTestSendPath, wireAlice, `{"peer":"bob-reference","retryKey":"spoofed","body":"not accepted","actor":"bob"}`, http.StatusBadRequest, nil)
	count(0)
	var accepted struct {
		ID string `json:"messageId"`
	}
	post(httpapi.PrivateTestSendPath, wireAlice, wirePayload, http.StatusOK, &accepted)
	first, err := sender.Send(ctx, reference, peerRef, request)
	if err != nil || first.ID.String() == "" || first.ID.String() != accepted.ID {
		t.Fatal("the exact HTTPS private receipt did not match a freshly authorized replay", err)
	}
	count(7)
	// The accepted send happened before the recipient had any issued session.
	// 该消息被接收时，接收者尚未获得任何已签发会话。
	authorityRows, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: &authorityTable, ConsistentRead: aws.Bool(true)})
	if err != nil || authorityRows == nil || len(authorityRows.LastEvaluatedKey) != 0 {
		t.Fatal("could not confirm the owned receiver was offline", err)
	}
	for _, item := range authorityRows.Items {
		if getString(item, "schema") == issuedSchema && getString(item, "account") == bob.Account() {
			t.Fatal("receiver had an issued session before offline acceptance")
		}
	}
	bobLogin := ownedEmulatorPoolUser(t, credential.emulator, credential.poolID, credential.clientID, "nexvox-emulated-recipient")
	bobActor := actor("bob", "bob-character")
	seedActor(ctx, bobActor)
	bobExternal := identity.IssuerSubject{Issuer: bobLogin.identity.Issuer, Subject: bobLogin.identity.Subject}
	bobTag, err := privateCognitoTag(bobExternal)
	if err != nil {
		t.Fatal(err)
	}
	bobDirectory := privateSenderDirectoryKey(tenant, bobTag)
	bobDirectory["schema"], bobDirectory["tenant"], bobDirectory["directory_tag"], bobDirectory["account"], bobDirectory["incarnation"] =
		str(privateSenderDirectorySchema), str(tenant.String()), str(bobTag.String()), str(bob.Account()), str(peerIncarnation.String())
	bobDirectory["revision"], bobDirectory["active"] = protectedUint(1), &types.AttributeValueMemberBOOL{Value: true}
	put(ctx, authorityTable, bobDirectory)
	wireBob := exchange(httpapi.PrivateTestExchangePath, bobLogin.token, bobActor.Character.String())
	bobRef, err := v2Sessions.Bind(ctx, wireBob)
	if err != nil {
		t.Fatal(err)
	}
	writeAliceAlias := func(revision uint64, account string) {
		row := privatePeerAliasKey(tenant, aliceRef)
		row["schema"], row["tenant"], row["reference"], row["account"], row["incarnation"] =
			str(privatePeerAliasSchema), str(tenant.String()), str(aliceRef.String()), str(account), str(actorIncarnation.String())
		row["revision"], row["active"] = protectedUint(revision), &types.AttributeValueMemberBOOL{Value: true}
		put(ctx, authorityTable, row)
	}
	writeAliceAlias(1, alice.Account())
	grantHistory := func(call context.Context, revision uint64, allow bool) {
		row := privateHistoryGrantKey(bob, alice)
		row["schema"], row["tenant"], row["viewer"], row["peer"] =
			str(privateHistoryGrantSchema), str(tenant.String()), str(bob.Account()), str(alice.Account())
		row["viewer_incarnation"], row["peer_incarnation"], row["revision"], row["allowed"] =
			str(peerIncarnation.String()), str(actorIncarnation.String()), protectedUint(revision), &types.AttributeValueMemberBOOL{Value: allow}
		put(call, authorityTable, row)
	}
	denyHistory := func() {
		t.Helper()
		if got, err := history.ReadPoint(ctx, bobRef, pair, bob, aliceRef, 1); !errors.Is(err, privatemessage.ErrDenied) || got != (PrivateHistoryResult{}) {
			t.Fatal("an unauthorized private history point disclosed a result", err)
		}
		if got, err := history.ReadLatest(ctx, bobRef, pair, bob, aliceRef); !errors.Is(err, privatemessage.ErrDenied) || got != (PrivateHistoryResult{}) {
			t.Fatal("an unauthorized private history preview disclosed its latest result", err)
		}
	}
	denyHistory()
	const recentBody = `{"peer":"alice-history-reference","limit":1}`
	post(httpapi.PrivateTestRecentPath, wireBob, recentBody, http.StatusNotFound, nil)
	post(httpapi.PrivateTestRecentPath, wireAlice, recentBody, http.StatusNotFound, nil)
	grantHistory(ctx, 1, true)
	if got, err := stale.ReadRecent(ctx, bobRef, aliceRef, 1); !errors.Is(err, privatemessage.ErrDenied) || got != nil {
		t.Fatal("the fixed route released history for a retired configured lifecycle", err)
	}
	var received struct {
		Messages []struct {
			ID   string `json:"messageId"`
			Body string `json:"body"`
		} `json:"messages"`
	}
	post(httpapi.PrivateTestRecentPath, wireBob, recentBody, http.StatusOK, &received)
	if len(received.Messages) != 1 || received.Messages[0].ID != accepted.ID || received.Messages[0].Body != request.Body {
		t.Fatal("the real offline recipient did not read the exact message over HTTPS")
	}
	if got, err := history.ReadLatest(ctx, bobRef, pair, bob, aliceRef); err != nil || got.ID != first.ID || got.Ordinal != 1 || got.Body != request.Body {
		t.Fatal("a fresh receiver could not read the exact offline message", err)
	}
	w.beforeHistoryBody = func(call context.Context) { grantHistory(call, 2, false) }
	denyHistory()
	if w.beforeHistoryBody != nil {
		t.Fatal("the release authorization race did not reach the body transaction")
	}
	grantHistory(ctx, 3, true)
	writeAliceAlias(2, "not-alice")
	denyHistory()
	writeAliceAlias(3, alice.Account())
	if again, err := sender.Send(ctx, reference, peerRef, request); err != nil || again != first {
		t.Fatal("replay did not return the exact prior receipt", err)
	}
	if _, err := sender.Send(ctx, reference, peerRef, req("same-retry", "changed")); !errors.Is(err, privatemessage.ErrConflict) {
		t.Fatal("changed content did not conflict", err)
	}
	setBlock(ctx, bob, alice, 2, true)
	denyHistory()
	denied(request)
	setBlock(ctx, bob, alice, 3, false)
	denyHistory()
	setBlock(ctx, alice, bob, 2, true)
	denied(req("blocked", "must not persist"))
	setBlock(ctx, alice, bob, 3, false)
	w.before = func(call context.Context) {
		setBlock(call, bob, alice, 4, true)
		setBlock(call, bob, alice, 5, false)
	}
	denied(req("block-race", "must not persist"))
	w.before = func(call context.Context) {
		setPeerAccount(call, 2, false)
	}
	denied(req("peer-race", "must not persist"))
	setPeerAccount(ctx, 3, true)
	w.before = func(call context.Context) {
		setPeerAlias(call, 2, "different-account")
		setPeerAlias(call, 3, bob.Account())
	}
	denied(req("mapping-race", "must not persist"))
	uncertain := req("late-result", "accepted without visible receipt")
	w.loseResult = true
	if got, err := sender.Send(ctx, reference, peerRef, uncertain); !errors.Is(err, privatemessage.ErrUnconfirmed) || got.ID.String() != "" || w.loseResult {
		t.Fatal("the late confirmed provider response produced a success", err)
	}
	count(12)
	if got, err := sender.Send(ctx, reference, peerRef, uncertain); err != nil || got.ID.String() == "" || got.ID == first.ID {
		t.Fatal("fresh replay could not resolve the previously ambiguous acceptance", err)
	}

	pairMap, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &messageTable, Key: privateForwardKey(pair), ConsistentRead: aws.Bool(true)})
	if err != nil || pairMap == nil {
		t.Fatal("the forward locator was not readable", err)
	}
	locator, err := readPrivateLocator(pair, privatePairEpochFor(pair, alice, actorIncarnation, peerIncarnation), pairMap.Item)
	if err != nil || locator.create || locator.ordinal != 2 {
		t.Fatal("the pair did not retain its locator and one ordinal per accepted message", err)
	}
	assertPointers := func(want int) {
		t.Helper()
		for _, view := range []privateHistoryPointer{
			{viewer: alice, incarnation: actorIncarnation, locator: locator.id},
			{viewer: bob, incarnation: peerIncarnation, locator: locator.id},
		} {
			rows, err := client.Query(ctx, &dynamodb.QueryInput{TableName: &messageTable, ConsistentRead: aws.Bool(true),
				KeyConditionExpression: aws.String("pk = :pk"), ExpressionAttributeValues: map[string]types.AttributeValue{":pk": view.key()["pk"]},
				Limit: aws.Int32(int32(want + 1)),
			})
			if err != nil || rows == nil || len(rows.Items) != want || len(rows.LastEvaluatedKey) != 0 {
				t.Fatal("the participant did not have the exact number of committed history pointers", err)
			}
			for i, row := range rows.Items {
				view.ordinal = uint64(i + 1)
				if !protectedExactKey(row, view.key()) || getString(row, "schema") != privateHistoryPointerSchema ||
					getString(row, "viewer") != view.viewer.Account() || protectedReadUint(row["ordinal"]) != view.ordinal ||
					protectedReadUint(row["first_block_revision"]) == 0 || protectedReadUint(row["second_block_revision"]) == 0 {
					t.Fatal("the provider did not preserve exact participant commit ordering or stored moderation versions")
				}
			}
		}
	}
	assertPointers(2)
	competitorAuthority, err := NewSessionAuthority(authorityTable, client)
	if err != nil {
		t.Fatal(err)
	}
	competitor, err := NewPrivateSend(competitorAuthority, messageTable, tenant, writer, 1)
	if err != nil {
		t.Fatal(err)
	}
	staleOrder := req("ordinal-contended", "second transaction must refresh its ordinal")
	w.before = func(call context.Context) {
		if receipt, err := competitor.Send(call, reference, peerRef, req("ordinal-winner", "the competing real provider write")); err != nil || receipt.ID.String() == "" {
			t.Fatal("the competing provider transaction did not advance commit order", err)
		}
	}
	if receipt, err := sender.Send(ctx, reference, peerRef, staleOrder); !errors.Is(err, privatemessage.ErrUnconfirmed) || receipt.ID.String() != "" {
		t.Fatal("the stale ordinal generated acceptance or overwrote the winning pointer", err)
	}
	assertPointers(3)
	count(17)
	if receipt, err := sender.Send(ctx, reference, peerRef, staleOrder); err != nil || receipt.ID.String() == "" {
		t.Fatal("a fresh authorized retry could not use the next commit ordinal", err)
	}
	assertPointers(4)
	count(22)

	checkRecentDenied := func(limit int) {
		t.Helper()
		if got, err := history.ReadRecent(ctx, bobRef, pair, bob, aliceRef, limit); !errors.Is(err, privatemessage.ErrDenied) || got != nil {
			t.Fatal("the private history window disclosed a partial or unauthorized result", err)
		}
	}
	if got, err := history.ReadRecent(ctx, bobRef, pair, bob, aliceRef, 3); err != nil || len(got) != 3 ||
		got[0].Ordinal != 4 || got[0].Body != staleOrder.Body || got[1].Ordinal != 3 ||
		got[1].Body != "the competing real provider write" || got[2].Ordinal != 2 || got[2].Body != uncertain.Body {
		t.Fatal("the receiver did not get one coherent newest-first history window", err)
	}
	checkRecentDenied(0)
	checkRecentDenied(privatemessage.MaxRecent + 1)
	checkRecentDenied(4)
	w.beforeHistoryBody = func(call context.Context) { grantHistory(call, 4, true) }
	checkRecentDenied(3)
	if w.beforeHistoryBody != nil {
		t.Fatal("the recent window did not reach the coherent body release")
	}
	if got, err := history.ReadRecent(ctx, bobRef, pair, bob, aliceRef, 3); err != nil || len(got) != 3 {
		t.Fatal("freshly authorized history did not recover after the revision change", err)
	}
	reverseKey := privateReverseKey(pair, locator.id)
	reverse, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &messageTable, Key: reverseKey, ConsistentRead: aws.Bool(true)})
	if err != nil || reverse == nil || len(reverse.Item) == 0 {
		t.Fatal("the corresponding reverse locator was not established", err)
	}
	w.before = func(call context.Context) {
		row := make(map[string]types.AttributeValue, len(reverse.Item))
		for k, v := range reverse.Item {
			row[k] = v
		}
		row["first"] = str("not-the-owned-pair")
		put(call, messageTable, row)
	}
	if got, err := sender.Send(ctx, reference, peerRef, req("wrong-reverse", "must not persist")); !errors.Is(err, privatemessage.ErrUnconfirmed) || got.ID.String() != "" {
		t.Fatal("a mismatched reverse locator permitted durable acceptance", err)
	}
	count(22)
	put(ctx, messageTable, reverse.Item)
	w.before = func(call context.Context) { setSenderDirectory(call, 3) }
	denied(req("sender-mapping-race", "must not persist"))
	denied(request)
	mint()
	w.before = func(call context.Context) {
		aliceActor.Generation++
		aliceActor.Revision++
		seedActor(call, aliceActor)
	}
	denied(req("sender-race", "must not persist"))
	mint()
	w.before = func(call context.Context) {
		setWriter(call, 2, false)
		setWriter(call, 3, true)
	}
	denied(req("old-writer", "must not persist"))
	denied(request)
	sender, err = NewPrivateSend(authority, messageTable, tenant, writer, 3)
	if err != nil {
		t.Fatal(err)
	}
	peerIncarnation, _ = message.ParseID("bob-recreated")
	setPeerAccount(ctx, 4, true)
	setPeerAlias(ctx, 4, bob.Account())
	denied(req("old-conversation-incarnation", "must not persist"))
	count(22)
	testOwnedAuthoritativePrivatePairs(t, ctx, sender, history, w, legacyReference, reference, alice, actorIncarnation, put, setBlock)
	t.Log("Real DynamoDB committed one receipt and intent, resolved replay, and denied bilateral, recipient and sender transaction races")
}
