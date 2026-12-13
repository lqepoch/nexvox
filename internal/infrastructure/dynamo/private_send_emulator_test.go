package dynamo

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

type interceptedPrivateSend struct {
	SessionAuthorityClient
	before     func(context.Context)
	loseResult bool
	inspect    func(*dynamodb.TransactWriteItemsInput)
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

func TestAWSEmulatorPrivateSendFencedAcceptance(t *testing.T) {
	if os.Getenv(localfixture.AWSEmulatorDirEnv) == "" || os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires the signed owned AWS Emulator")
	}
	credential := ownedEmulatorAccessToken(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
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
	grant := privateSendGrantKey(scope)
	grant["schema"], grant["tenant"], grant["sender"], grant["recipient"] = str(privateSendGrantSchema), str(tenant.String()), str(alice.Account()), str(bob.Account())
	grant["revision"], grant["allowed"] = protectedUint(1), &types.AttributeValueMemberBOOL{Value: true}
	put(ctx, authorityTable, grant)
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
	first, err := sender.Send(ctx, reference, peerRef, request)
	if err != nil || first.ID.String() == "" {
		t.Fatal("owned exact private send did not commit", err)
	}
	count(5)
	if again, err := sender.Send(ctx, reference, peerRef, request); err != nil || again != first {
		t.Fatal("replay did not return the exact prior receipt", err)
	}
	if _, err := sender.Send(ctx, reference, peerRef, req("same-retry", "changed")); !errors.Is(err, privatemessage.ErrConflict) {
		t.Fatal("changed content did not conflict", err)
	}
	setBlock(ctx, bob, alice, 2, true)
	denied(request)
	setBlock(ctx, bob, alice, 3, false)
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
	count(8)
	if got, err := sender.Send(ctx, reference, peerRef, uncertain); err != nil || got.ID.String() == "" || got.ID == first.ID {
		t.Fatal("fresh replay could not resolve the previously ambiguous acceptance", err)
	}

	pairMap, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &messageTable, Key: privateForwardKey(pair), ConsistentRead: aws.Bool(true)})
	if err != nil || pairMap == nil {
		t.Fatal("the forward locator was not readable", err)
	}
	locator, err := readPrivateLocator(pair, privatePairEpochFor(pair, alice, actorIncarnation, peerIncarnation), pairMap.Item)
	if err != nil || locator.create {
		t.Fatal("the pair did not retain its original locator", err)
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
	count(8)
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
	count(8)
	t.Log("Real DynamoDB committed one receipt and intent, resolved replay, and denied bilateral, recipient and sender transaction races")
}
