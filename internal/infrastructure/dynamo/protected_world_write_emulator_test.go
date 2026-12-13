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

	"github.com/lqepoch/nexvox/internal/app/durablehistory"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

type worldReceiptFixture struct {
	*dynamodb.Client
	withholdWrite bool
	coherentReads int
	pointReads    int
}

func (f *worldReceiptFixture) TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	if f.withholdWrite {
		return nil, errors.New("owned provider transport test")
	}
	return f.Client.TransactWriteItems(ctx, in, opts...)
}

func (f *worldReceiptFixture) TransactGetItems(ctx context.Context, in *dynamodb.TransactGetItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error) {
	f.coherentReads++
	return f.Client.TransactGetItems(ctx, in, opts...)
}

func (f *worldReceiptFixture) GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	f.pointReads++
	return f.Client.GetItem(ctx, in, opts...)
}

func TestAWSEmulatorProtectedWorldSendFencing(t *testing.T) {
	t.Run("legacy-ordinary-layout", func(t *testing.T) { verifyProtectedWorldFencingAndIsolation(t, OutboxLayoutV1, true) })
	t.Run("v2-ordinary-layout", func(t *testing.T) { verifyProtectedWorldFencingAndIsolation(t, OutboxLayoutV2, false) })
}

func verifyProtectedWorldFencingAndIsolation(t *testing.T, layout OutboxLayout, leasedReader bool) {
	t.Helper()
	if os.Getenv(localfixture.AWSEmulatorDirEnv) == "" || os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires the owned AWS Emulator integration runner")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	authorityTable := localfixture.Table(t, ctx, client)
	var messagesTable string
	if leasedReader {
		messagesTable = localfixture.TableWithGenerationStream(t, ctx, client)
	} else {
		messagesTable = localfixture.Table(t, ctx, client)
	}
	tenant, _ := channel.ParseTenantID("send-tenant")
	world, _ := channel.ParseWorldID("send-world")
	room, _ := channel.ParseChannelID("send-room")
	route, _ := channel.NewWorldChannelKey(tenant, world, room)
	account, _ := identity.ParseUserID("send-account")
	character, _ := message.ParseID("send-character")
	issuer, _ := message.ParseID("send-issuer")
	audience, _ := message.ParseID("send-audience")
	actor := identity.ProtectedActor{Tenant: tenant, Account: account, Character: character, World: world, Generation: 1, Revision: 1}
	bindingKey := protectedBindingKey(tenant, account)
	until := time.Now().Add(time.Minute)
	seed := func() {
		t.Helper()
		item := protectedActorItem(actor)
		item["pk"], item["sk"], item["schema"] = bindingKey["pk"], bindingKey["sk"], protectedS(bindingSchema)
		item["active"], item["valid_ns"] = &types.AttributeValueMemberBOOL{Value: true}, protectedInt(until.UnixNano())
		if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &authorityTable, Item: item}); err != nil {
			t.Fatal("could not provision the owned World session binding")
		}
	}
	seed()
	authority, err := NewSessionAuthority(authorityTable, client)
	if err != nil {
		t.Fatal(err)
	}
	verifier, signed := signedProtectedCredential(t)
	app, err := identity.NewProtectedSessions(protectedAccountFixture{verifier, tenant, account}, authority, identity.SessionConfig{
		Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: 30 * time.Second, Timeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	token, _, err := app.Exchange(ctx, signed, character)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := app.Bind(ctx, token.Reveal())
	if err != nil {
		t.Fatal(err)
	}
	proof, err := ref.WorldSendFence(ctx, route)
	if err != nil {
		t.Fatal(err)
	}
	observed := &worldReceiptFixture{Client: client}
	repo, err := NewRepositoryWithLayout(observed, messagesTable, layout)
	if err != nil {
		t.Fatal(err)
	}
	legacyFenced, err := NewFencedLegacyRepository(observed, messagesTable, route, 1)
	if err != nil {
		t.Fatal(err)
	}
	if unsafe, err := NewProtectedWorldAppender(legacyFenced, authorityTable); !errors.Is(err, ErrInvalid) || unsafe != nil {
		t.Fatal("ordinary writer fencing/history ownership must not be reused for protected writes")
	}
	writer, err := NewProtectedWorldAppender(repo, authorityTable)
	if err != nil {
		t.Fatal(err)
	}
	envelope := func(id, text string) message.Envelope {
		t.Helper()
		mid, _ := message.ParseID(id)
		e, err := message.NewEnvelope(mid, text, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	accepted := envelope("protected-accepted", "first message")
	r, err := writer.Append(ctx, proof, route, "protected-key", accepted)
	if err != nil || r.Envelope.ID() != accepted.ID() {
		t.Fatal("the actual session-fenced transaction did not confirm its original message", err)
	}
	legacy := envelope("legacy-same-key", "legacy message")
	if ordinary, err := repo.Append(ctx, route, account.String(), "protected-key", legacy); err != nil || ordinary.Envelope.ID() != legacy.ID() {
		t.Fatal("the protected receipt must not occupy the existing legacy receipt namespace", err)
	}
	protectedMessagePK, protectedOutboxPK := protectedWorldAddresses(tenant, accepted.ID())
	readRow := func(pk, sk string) map[string]types.AttributeValue {
		t.Helper()
		row, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &messagesTable, Key: map[string]types.AttributeValue{
			"pk": str(pk), "sk": str(sk),
		}, ConsistentRead: aws.Bool(true)})
		if err != nil || row == nil {
			t.Fatal("could not inspect the owned storage row")
		}
		return row.Item
	}
	acceptedActor := actor
	verifyAcceptedActor := func() {
		t.Helper()
		row := readRow(protectedMessagePK, messageSK)
		if getString(row, "schema") != protectedWorldMessageSchema || getString(row, "body") != accepted.Body() {
			t.Fatal("protected append did not persist the original body")
		}
		if sender, ok := decodeProtectedActor(row); !ok || sender != acceptedActor {
			t.Fatal("protected append did not preserve the exact accepted sender")
		}
		for _, attr := range []string{"token", "digest", "issuer", "audience", "expires_ns"} {
			if _, exists := row[attr]; exists {
				t.Fatal("protected message persisted session credential metadata")
			}
		}
	}
	verifyAcceptedActor()
	if row := readRow(messagePartitionKey(tenant, legacy.ID()), messageSK); getString(row, "body") != legacy.Body() || row["generation"] != nil || row["character"] != nil {
		t.Fatal("the ordinary message no longer retains its existing schema")
	}
	if row := readRow(protectedOutboxPK, outboxSK); getString(row, "schema") != protectedWorldOutboxSchema || getString(row, "state") != "pending" {
		t.Fatal("protected append did not persist a separate unpublished intent")
	}
	if len(readRow(messagePartitionKey(tenant, accepted.ID()), messageSK)) != 0 {
		t.Fatal("ordinary message hydration key can read a protected body")
	}
	for _, ordinary := range []OutboxLayout{OutboxLayoutV1, OutboxLayoutV2} {
		leaseRepo, err := NewLeaseRepositoryWithLayout(client, messagesTable, time.Now, ordinary)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := leaseRepo.Claim(ctx, tenant, accepted.ID(), "ordinary-worker", time.Second); !errors.Is(err, ErrNotClaimable) {
			t.Fatal("ordinary worker did not exclude the protected intent", err)
		}
		if ordinary == layout {
			lease, err := leaseRepo.Claim(ctx, tenant, legacy.ID(), "ordinary-worker", time.Second)
			if err != nil || lease.MessageID() != legacy.ID() {
				t.Fatal("the ordinary layout no longer claims its own valid intent", err)
			}
		}
	}
	retry := envelope("protected-retry", accepted.Body())
	if r, err = writer.Append(ctx, proof, route, "protected-key", retry); err != nil || r.Envelope.ID() != accepted.ID() ||
		observed.coherentReads != 1 || observed.pointReads != 0 {
		t.Fatal("a current replay must confirm only the exact original receipt with one coherent read", err)
	}
	if _, err = writer.Append(ctx, proof, route, "protected-key", envelope("protected-conflict", "different body")); !errors.Is(err, ErrConflict) ||
		observed.coherentReads != 2 || observed.pointReads != 0 {
		t.Fatal("a conflicting replay must not become an acceptance", err)
	}
	actor.Generation++
	actor.Revision++
	seed()
	rejected := envelope("protected-stale", "stale authority")
	if r, err = writer.Append(ctx, proof, route, "stale-key", rejected); !errors.Is(err, identity.ErrUnauthenticated) ||
		r.Envelope.ID().String() != "" || observed.coherentReads != 2 {
		t.Fatal("a definitive stale generation did not deny before receipt reads", err)
	}
	if r, err = writer.Append(ctx, proof, route, "protected-key", retry); !errors.Is(err, identity.ErrUnauthenticated) ||
		r.Envelope.ID().String() != "" || observed.coherentReads != 2 {
		t.Fatal("a definitive stale generation disclosed or looked up an earlier receipt", err)
	}
	// Exercise a separately ambiguous transport failure: the actual read must still require current authority.
	// 单独测试传输结果不确定时，实际读取仍必须要求当前权威。
	observed.withholdWrite = true
	if r, err = writer.Append(ctx, proof, route, "protected-key", retry); !errors.Is(err, identity.ErrUnauthenticated) ||
		r.Envelope.ID().String() != "" || observed.coherentReads != 3 || observed.pointReads != 0 {
		t.Fatal("ambiguous write recovery exposed a receipt under stale authority", err)
	}
	rejectedMessagePK, rejectedOutboxPK := protectedWorldAddresses(tenant, rejected.ID())
	for _, key := range [][2]string{{rejectedMessagePK, messageSK}, {rejectedOutboxPK, outboxSK}} {
		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: &messagesTable, Key: map[string]types.AttributeValue{
				"pk": str(key[0]), "sk": str(key[1]),
			}, ConsistentRead: aws.Bool(true),
		})
		if err != nil || out == nil || len(out.Item) != 0 {
			t.Fatal("a rejected protected write left visible message or outbox state")
		}
	}
	out, err := client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &messagesTable, Key: map[string]types.AttributeValue{
			"pk": str("TENANT#" + tenant.String() + "#PROTECTED-SEND#" + hash(account.String(), "stale-key")), "sk": str(receiptSK),
		}, ConsistentRead: aws.Bool(true),
	})
	if err != nil || out == nil || len(out.Item) != 0 {
		t.Fatal("a rejected protected write left a visible receipt")
	}
	observed.withholdWrite = false
	renewedToken, _, err := app.Exchange(ctx, signed, character)
	if err != nil {
		t.Fatal(err)
	}
	renewedRef, err := app.Bind(ctx, renewedToken.Reveal())
	if err != nil {
		t.Fatal(err)
	}
	renewedProof, err := renewedRef.WorldSendFence(ctx, route)
	if err != nil {
		t.Fatal(err)
	}
	if _, renewed, _, valid := renewedProof.StorageSnapshot(); !valid || renewed.Actor != actor {
		t.Fatal("renewed proof did not bind successfully")
	}
	if r, err = writer.Append(ctx, renewedProof, route, "protected-key", retry); err != nil || r.Envelope.ID() != accepted.ID() {
		t.Fatal("a currently authorized retry did not recover the original acceptance", err)
	}
	verifyAcceptedActor()
	retryMessagePK, retryOutboxPK := protectedWorldAddresses(tenant, retry.ID())
	if len(readRow(retryMessagePK, messageSK)) != 0 || len(readRow(retryOutboxPK, outboxSK)) != 0 {
		t.Fatal("retry under renewed authority left a second message or pending intent")
	}
	if leasedReader {
		verifyOwnedLeasedWorldRoutes(t, ctx, client, repo, authorityTable, renewedRef, route)
		verifyAcceptedAudienceFence(t, ctx, client, repo, authorityTable, renewedRef, renewedProof, route)
	}

}

func verifyOwnedLeasedWorldRoutes(t *testing.T, ctx context.Context, client *dynamodb.Client, repo *Repository, authorityTable string, ref identity.SessionReference, first channel.WorldChannelKey) {
	t.Helper()
	a, err := NewRouteFencedProtectedWorldAppender(repo, authorityTable)
	if err != nil {
		t.Fatal(err)
	}
	makeRoute := func(name string) channel.WorldChannelKey {
		t.Helper()
		id, _ := channel.ParseChannelID(name)
		route, err := channel.NewWorldChannelKey(first.Tenant(), first.World(), id)
		if err != nil {
			t.Fatal(err)
		}
		return route
	}
	second, unresolved := makeRoute("send-room-two"), makeRoute("send-room-unconfigured")
	markers := make(map[message.ID]map[string]types.AttributeValue)
	markerRow := func(marker map[string]types.AttributeValue) map[string]types.AttributeValue {
		t.Helper()
		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: &repo.table, ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{"pk": marker["pk"], "sk": marker["sk"]},
		})
		if err != nil || out == nil {
			t.Fatalf("could not read the owned protected due row: %v", err)
		}
		return out.Item
	}
	accept := func(route channel.WorldChannelKey, key string) message.ID {
		t.Helper()
		grant, err := NewProtectedWorldGrantOwner(authorityTable, route, WorldGrantSend, client)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := grant.Set(ctx, 0, true); err != nil {
			t.Fatal(err)
		}
		fence, err := ref.WorldSendFence(ctx, route)
		if err != nil {
			t.Fatal(err)
		}
		id, _ := message.ParseID(key)
		e, err := message.NewEnvelope(id, key, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if receipt, err := a.Append(ctx, fence, route, key, e); err != nil || receipt.Envelope.ID() != id {
			t.Fatalf("could not accept owned route: %v", err)
		}
		marker, err := protectedWorldDueMarker(route, id, e.AcceptedAt(), 1)
		if err != nil {
			t.Fatal(err)
		}
		row := markerRow(marker)
		if len(row) != 5 || getString(row, "schema") != protectedWorldDueSchema ||
			getString(row, "message_id") != id.String() || protectedReadUint(row["send_grant_revision"]) != 1 {
			t.Fatal("guarded acceptance did not commit its exact content-free marker")
		}
		markers[id] = marker
		again, _ := message.ParseID(key + "-retry")
		retry, _ := message.NewEnvelope(again, key, e.AcceptedAt())
		if receipt, err := a.Append(ctx, fence, route, key, retry); err != nil || receipt.Envelope.ID() != id {
			t.Fatalf("guarded idempotency did not retain the first receipt: %v", err)
		}
		rolledBack, err := protectedWorldDueMarker(route, again, retry.AcceptedAt(), 1)
		if err != nil || len(markerRow(rolledBack)) != 0 {
			t.Fatal("a rolled-back guarded attempt left a due marker")
		}
		reader, err := newProtectedWorldDueReader(client, repo.table, route, [32]byte{4})
		if err != nil {
			t.Fatal(err)
		}
		lane := protectedWorldDueLane(route, id)
		before, err := reader.lanePage(ctx, lane, e.AcceptedAt().Add(-time.Nanosecond), 1, nil)
		if err != nil || len(before.wakes) != 0 || before.next != nil {
			t.Fatal("an owned due query crossed its cutoff", err)
		}
		ready, err := reader.lanePage(ctx, lane, e.AcceptedAt(), 1, nil)
		stamp, _ := e.AcceptedAt().MarshalText()
		if err != nil || len(ready.wakes) != 1 || ready.next != nil ||
			ready.wakes[0] != (ProtectedWorldWake{Route: route, MessageID: id, revision: 1, accepted: string(stamp)}) {
			t.Fatal("owned due query did not return its exact protected wake", err)
		}
		return id
	}
	want := map[channel.WorldChannelKey]message.ID{first: accept(first, "shard-route-one"), second: accept(second, "shard-route-two")}
	got := make(map[channel.WorldChannelKey]int, len(want))
	publish := func(_ context.Context, route channel.WorldChannelKey, envelope message.Envelope) error {
		if want[route] != envelope.ID() {
			t.Fatal("leased reader dispatched across an unowned route")
		}
		got[route]++
		return nil
	}
	config := map[channel.WorldChannelKey]worldruntime.ProtectedPublication{first: publish, second: publish}
	streamClient, arn, shard, closeStream := openOwnedTableStream(t, ctx, repo.table)
	defer closeStream()
	leases, err := newProtectedShardLeases(client, authorityTable, repo.table, arn, 30*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	active, err := a.openLeasedWorldShard(ctx, streamClient, leases, shard, "first-shard-reader", config)
	if err != nil {
		t.Fatal(err)
	}
	if other, err := a.openLeasedWorldShard(ctx, streamClient, leases, shard, "competing-reader", config); other != nil || !errors.Is(err, ErrNotClaimable) {
		t.Fatalf("same physical shard accepted a competing reader: %v", err)
	}
	delete(config, second)
	poll := func(condition func(string, error) bool) {
		t.Helper()
		until, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		for {
			at, err := active.Poll(until)
			if condition(at, err) {
				return
			}
			if err != nil {
				t.Fatalf("leased stream poll failed: %v", err)
			}
			select {
			case <-until.Done():
				t.Fatal("owned shard was not observed within the test budget")
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	poll(func(at string, err error) bool { return err == nil && at != "" && got[first] == 1 && got[second] == 1 })
	for _, id := range want {
		if len(markerRow(markers[id])) != 0 {
			t.Fatal("confirmed protected delivery was not settled with its due marker")
		}
	}
	deferred := accept(unresolved, "shard-route-unconfigured")
	poll(func(at string, err error) bool {
		if !errors.Is(err, ErrInvalidWorldWake) {
			return false
		}
		cursor, readErr := leases.read(ctx, shard)
		if at == "" || readErr != nil || cursor.sequence != at || got[first] != 1 || got[second] != 1 || got[unresolved] != 0 {
			t.Fatalf("unresolved route failed to hold the exact durable prefix: %v", readErr)
		}
		return true
	})
	t.Log("One leased owned stream guarded two World routes and held an unresolved wake before checkpoint")
	if len(markerRow(markers[deferred])) != 5 {
		t.Fatal("held unowned-route intent lost its due marker")
	}
	if err := a.DispatchExact(ctx, unresolved, deferred, "owned-unknown-test", func(context.Context, channel.WorldChannelKey, message.Envelope) error {
		return errors.New("owned broker reply withheld")
	}); !errors.Is(err, ErrUnknown) {
		t.Fatalf("ambiguous attempt was not held: %v", err)
	}
	if len(markerRow(markers[deferred])) != 5 {
		t.Fatal("ambiguous publishing lost its durable due marker")
	}
	if err := a.RecoverExact(ctx, unresolved, deferred, "owned-repair-test", func(context.Context, channel.WorldChannelKey, message.Envelope) error {
		t.Fatal("ambiguous publishing must never be automatically replayed")
		return nil
	}); !errors.Is(err, ErrNotClaimable) {
		t.Fatalf("ambiguous publishing unexpectedly became claimable: %v", err)
	}
	t.Log("Protected due evidence: atomic rollback, confirmed removal and held ambiguous publish")
	t.Log("Protected due query reproduced the exact authorized-route pointer at the cutoff")
	repairRoute := makeRoute("send-room-due-only")
	repairID := accept(repairRoute, "shard-route-due-only")
	reader, err := newProtectedWorldDueReader(client, repo.table, repairRoute, [32]byte{3})
	if err != nil {
		t.Fatal(err)
	}
	repairPage, err := reader.lanePage(ctx, protectedWorldDueLane(repairRoute, repairID), time.Now(), 1, nil)
	if err != nil || len(repairPage.wakes) != 1 {
		t.Fatal("explicit repair scope could not find the unconsumed wake", err)
	}
	attempts := 0
	scope := func(call context.Context, route channel.WorldChannelKey, id message.ID, run worldruntime.ProtectedDispatchRun) error {
		if route != repairRoute || id != repairID {
			t.Fatal("repair widened its owned route or message")
		}
		return run(call, func(_ context.Context, gotRoute channel.WorldChannelKey, gotMessage message.Envelope) error {
			if gotRoute != repairRoute || gotMessage.ID() != repairID {
				t.Fatal("repair dispatched an unexpected message")
			}
			attempts++
			return nil
		})
	}
	wake := repairPage.wakes[0]
	stale := wake
	stale.revision++
	if err := reader.dispatch(ctx, a, stale, "owned-due-repair", scope); !errors.Is(err, ErrInvalidWorldWake) || attempts != 0 {
		t.Fatal("repair accepted a stale send-grant witness", err)
	}
	for range 2 {
		if err := reader.dispatch(ctx, a, wake, "owned-due-repair", scope); err != nil {
			t.Fatal("explicit repair could not reconcile the unconsumed wake", err)
		}
	}
	if attempts != 1 || len(markerRow(markers[repairID])) != 0 {
		t.Fatal("explicit repair duplicated publication or left a confirmed due row")
	}
	t.Log("Protected due repair used the exact owned scope once without consuming the Stream record")
	revokedRoute := makeRoute("send-room-due-revoked")
	revokedID := accept(revokedRoute, "shard-route-due-revoked")
	revokedReader, err := newProtectedWorldDueReader(client, repo.table, revokedRoute, [32]byte{3})
	if err != nil {
		t.Fatal(err)
	}
	revokedPage, err := revokedReader.lanePage(ctx, protectedWorldDueLane(revokedRoute, revokedID), time.Now(), 1, nil)
	if err != nil || len(revokedPage.wakes) != 1 {
		t.Fatal("could not witness the candidate before route revocation", err)
	}
	grant, err := NewProtectedWorldGrantOwner(authorityTable, revokedRoute, WorldGrantSend, client)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := grant.Set(ctx, 1, false); err != nil {
		t.Fatal("could not revoke the exact owned send route", err)
	}
	revokedScope := func(call context.Context, route channel.WorldChannelKey, id message.ID, run worldruntime.ProtectedDispatchRun) error {
		if route != revokedRoute || id != revokedID {
			t.Fatal("revocation test used the wrong repair scope")
		}
		return run(call, func(context.Context, channel.WorldChannelKey, message.Envelope) error {
			t.Fatal("revoked due wake reached the publication callback")
			return nil
		})
	}
	if err := revokedReader.dispatch(ctx, a, revokedPage.wakes[0], "owned-due-repair", revokedScope); !errors.Is(err, identity.ErrUnauthenticated) ||
		len(markerRow(markers[revokedID])) != 5 {
		t.Fatal("due repair did not retain but reject the revoked candidate", err)
	}
	t.Log("Protected due repair denied a durably revoked route while retaining its candidate")
}

func verifyAcceptedAudienceFence(t *testing.T, ctx context.Context, client *dynamodb.Client, repo *Repository, authorityTable string,
	ref identity.SessionReference, proof identity.WorldSendSession, route channel.WorldChannelKey,
) {
	t.Helper()
	live, err := NewProtectedWorldGrantOwner(authorityTable, route, WorldGrantSubscribe, client)
	if err != nil {
		t.Fatal(err)
	}
	set := func(revision uint64, enabled bool) {
		t.Helper()
		got, err := live.Set(ctx, revision, enabled)
		if err != nil || got != revision+1 {
			t.Fatal("could not advance the owned reception scope", err)
		}
	}
	set(0, true)
	writer, err := NewAudienceFencedProtectedWorldAppender(repo, authorityTable)
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := NewRouteFencedProtectedWorldAppender(repo, authorityTable)
	if err != nil {
		t.Fatal(err)
	}
	makeMessage := func(id string) message.Envelope {
		mid, _ := message.ParseID(id)
		env, _ := message.NewEnvelope(mid, "owned audience fenced", time.Now())
		return env
	}
	first := makeMessage("audience-bound-first")
	if out, err := writer.Append(ctx, proof, route, "audience-first", first); err != nil || out.Envelope.ID() != first.ID() {
		t.Fatal("could not capture the trusted reception revision at acceptance", err)
	}
	if loaded, err := writer.Pending(ctx, route, first.ID()); err != nil || loaded.AudienceRevision != 1 || loaded.Revision != 1 {
		t.Fatal("guarded write did not bind both independent revisions", err)
	}
	if _, err := legacy.ClaimOnce(ctx, route, first.ID(), "old-writer"); !errors.Is(err, ErrNotClaimable) {
		t.Fatal("old publisher could claim an audience-bound message", err)
	}
	if prior, err := writer.Append(ctx, proof, route, "audience-first", makeMessage("audience-same-retry")); err != nil ||
		prior.Envelope.ID() != first.ID() {
		t.Fatal("unchanged audience could not reconcile the original acceptance", err)
	}
	set(1, false)
	set(2, true)
	if _, err := writer.ClaimOnce(ctx, route, first.ID(), "new-audience"); !errors.Is(err, ErrNotClaimable) {
		t.Fatal("old audience intent was claimable in the new revision", err)
	}
	if prior, err := writer.Append(ctx, proof, route, "audience-first", makeMessage("audience-replay")); !errors.Is(err, identity.ErrUnauthenticated) ||
		prior.Envelope.ID().String() != "" {
		t.Fatal("new audience recovered an earlier acceptance receipt", err)
	}
	second := makeMessage("audience-bound-second")
	if _, err := writer.Append(ctx, proof, route, "audience-second", second); err != nil {
		t.Fatal("could not write the same owned route at its new revision", err)
	}
	claim, err := writer.ClaimOnce(ctx, route, second.ID(), "audience-owner")
	if err != nil {
		t.Fatal("could not claim the current audience intent", err)
	}
	set(3, true)
	if err := writer.PublishClaim(ctx, claim, func(context.Context, ProtectedWorldIntent) error {
		t.Fatal("a claim from an old audience reached the publisher after the scope changed")
		return nil
	}); !errors.Is(err, ErrUnknown) {
		t.Fatal("publication phase did not fail closed when the durable revision changed", err)
	}
	t.Log("Protected World acceptance pinned the viewer audience and blocked previous revisions at claim and publication")
	third := makeMessage("audience-bound-due-active")
	if _, err := writer.Append(ctx, proof, route, "audience-repair-current", third); err != nil {
		t.Fatal("could not accept an explicit bound repair candidate", err)
	}
	reader, err := newScopedProtectedDueReader(client, repo.table, route, [32]byte{19}, true)
	if err != nil {
		t.Fatal(err)
	}
	page, err := reader.lanePage(ctx, protectedDueLane(route, third.ID(), true), time.Now(), 1, nil)
	if err != nil {
		t.Fatal("could not read the bound signed due page", err)
	}
	var wake ProtectedWorldWake
	for _, item := range page.wakes {
		if item.MessageID == third.ID() {
			wake = item
		}
	}
	if wake.Route != route || wake.revision != 1 || wake.audienceRevision != 4 {
		t.Fatal("audience due query did not return the exact independent revisions")
	}
	attempts := 0
	scope := func(call context.Context, selected channel.WorldChannelKey, viewer uint64, id message.ID, run func(context.Context, worldruntime.ProtectedAudiencePublication) error) error {
		if selected != route || viewer != 4 || id != third.ID() {
			return ErrInvalidWorldWake
		}
		return run(call, func(_ context.Context, gotRoute channel.WorldChannelKey, gotViewer uint64, got message.Envelope) error {
			if gotRoute != route || gotViewer != 4 || got.ID() != third.ID() {
				return ErrInvalidWorldWake
			}
			attempts++
			return nil
		})
	}
	owners, err := newProtectedDueOwners(client, authorityTable, repo.table, route, 0)
	if err != nil {
		t.Fatal(err)
	}
	prior, err := owners.acquire(ctx, "owned-pinned-due", 20*time.Second)
	if err != nil || prior.epoch != 1 {
		t.Fatal("could not acquire the exact owned repair scope", err)
	}
	if contender, err := owners.acquire(ctx, "other-due-owner", 20*time.Second); contender != nil || !errors.Is(err, ErrLeaseLost) {
		t.Fatal("a second repair owner acquired the same route", err)
	}
	current, err := owners.renew(ctx, prior, 20*time.Second)
	if err != nil || current.epoch != prior.epoch || current.until <= prior.until {
		t.Fatal("could not renew the exact owned due permit", err)
	}
	if err := reader.dispatchAudience(ctx, writer, wake, "owned-pinned-due", scope, prior); !errors.Is(err, ErrNotClaimable) || attempts != 0 {
		t.Fatal("a replaced permit could still claim a due candidate", err)
	}
	for range 2 {
		if err := reader.dispatchAudience(ctx, writer, wake, "owned-pinned-due", scope, current); err != nil {
			t.Fatal("could not reconcile the same witnessed audience intent", err)
		}
	}
	if attempts != 1 {
		t.Fatal("audience-bound dispatch was not once-only through the pinned callback")
	}
	t.Log("Protected due repair retained the exact viewer revision across query, claim, callback and confirmation")
	pointers, err := NewHistoryReader(client, repo.table)
	if err != nil {
		t.Fatal(err)
	}
	bodies, err := NewHistoryHydrator(client, repo.table)
	if err != nil {
		t.Fatal(err)
	}
	window := HistoryWindow{From: first.AcceptedAt().Add(-time.Second), Through: time.Now()}
	layout := HistoryLayout{Route: route, Epoch: 1, Shards: 4, AudienceRevision: 4}
	candidates, err := pointers.Candidates(ctx, layout, window, HistoryAnchor{}, 8)
	if err != nil || len(candidates) != 1 || candidates[0].ID != third.ID() || !candidates[0].AcceptedAt.Equal(third.AcceptedAt()) {
		t.Fatal("protected history did not find exactly the accepted message for its viewer epoch", err)
	}
	found, err := bodies.HydrateProtectedAudience(ctx, layout, candidates)
	if err != nil || len(found) != 1 || found[0] != third {
		t.Fatal("protected history pointer did not hydrate its exact immutable record", err)
	}
	older := layout
	older.AudienceRevision = 1
	if rows, err := bodies.HydrateProtectedAudience(ctx, older, candidates); err == nil || rows != nil {
		t.Fatal("the protected body reader crossed the authorized layout's audience revision")
	}
	ordinary := layout
	ordinary.AudienceRevision = 0
	if candidates, err := pointers.Candidates(ctx, ordinary, window, HistoryAnchor{}, 8); err != nil || len(candidates) != 0 {
		t.Fatal("ordinary history scanned or hydrated a protected pointer namespace", err)
	}
	t.Log("Owned protected snapshot storage indexed exact accepted World bodies without crossing viewer revision or the ordinary namespace")
	historyGrant, err := NewProtectedWorldGrantOwner(authorityTable, route, WorldGrantHistory, client)
	if err != nil {
		t.Fatal(err)
	}
	fixture := &ownedSnapshotRevocationFixture{Client: client}
	snapshot, err := NewOwnedWorldSnapshotReader(fixture, authorityTable, repo.table, ref, layout, window)
	if err != nil {
		t.Fatal(err)
	}
	active, _ := ref.Initial()
	query := durablehistory.Request{Actor: history.Actor{Tenant: route.Tenant(), Subject: active.Actor.Character.String()},
		Route: route, Window: history.Filter(window), PageSize: 8}
	if page, err := snapshot.Read(ctx, query); !errors.Is(err, history.ErrNotFound) || len(page.Messages) != 0 {
		t.Fatal("a live viewer grant alone allowed the protected snapshot", err)
	}
	if _, err := historyGrant.Set(ctx, 0, true); err != nil {
		t.Fatal(err)
	}
	foreign := query
	foreign.Actor.Subject = "another-character"
	if page, err := snapshot.Read(ctx, foreign); !errors.Is(err, history.ErrNotFound) || len(page.Messages) != 0 {
		t.Fatal("a different actor reused the sealed snapshot session", err)
	}
	if page, err := snapshot.Read(ctx, query); err != nil || len(page.Messages) != 1 || page.Messages[0] != third {
		t.Fatal("a fully authorized protected snapshot did not return the exact viewer's record", err)
	}
	fixture.afterHydrate = func(call context.Context) {
		t.Helper()
		if _, err := historyGrant.Set(call, 1, false); err != nil {
			t.Fatal("could not revoke the standalone history grant during hydration", err)
		}
	}
	if page, err := snapshot.Read(ctx, query); !errors.Is(err, history.ErrNotFound) || len(page.Messages) != 0 {
		t.Fatal("revoked historical authority released a batch after hydration", err)
	}
	t.Log("Owned protected snapshot required an independent history grant and withheld a whole batch after grant revocation")
	verifyWorldReplyAuthorityInterleavings(t, ctx, client, repo.table, authorityTable, ref, proof, route, third, historyGrant)
}

type worldReplyInterleaving struct {
	*dynamodb.Client
	beforeWrite   func(context.Context)
	afterReplyGet func(context.Context)
}

func (f *worldReplyInterleaving) TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	if hook := f.beforeWrite; hook != nil {
		f.beforeWrite = nil
		hook(ctx)
	}
	return f.Client.TransactWriteItems(ctx, in, opts...)
}

func (f *worldReplyInterleaving) GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	out, err := f.Client.GetItem(ctx, in, opts...)
	if hook := f.afterReplyGet; err == nil && hook != nil && in.ProjectionExpression != nil {
		f.afterReplyGet = nil
		hook(ctx)
	}
	return out, err
}

func verifyWorldReplyAuthorityInterleavings(t *testing.T, ctx context.Context, client *dynamodb.Client, messages, authority string,
	ref identity.SessionReference, proof identity.WorldSendSession, route channel.WorldChannelKey, original message.Envelope, grants *ProtectedWorldGrantOwner,
) {
	t.Helper()
	set := func(call context.Context, rev uint64, on bool) {
		t.Helper()
		if revision, err := grants.Set(call, rev, on); err != nil || revision != rev+1 {
			t.Fatal("could not order exact World history policy transition", err)
		}
	}
	set(ctx, 2, true)
	hook := &worldReplyInterleaving{Client: client}
	repo, err := NewRepository(hook, messages)
	if err != nil {
		t.Fatal(err)
	}
	sender, err := NewReplyEnabledProtectedWorldAppender(repo, authority, original.AcceptedAt().Add(-time.Second))
	if err != nil {
		t.Fatal(err)
	}
	makeReply := func(id string, target message.ID) message.Envelope {
		t.Helper()
		key, _ := message.ParseID(id)
		env, err := message.NewReplyEnvelope(key, "same reply body", time.Now(), target)
		if err != nil {
			t.Fatal(err)
		}
		return env
	}
	valid := makeReply("reply-proof-stable", original.ID())
	if receipt, err := sender.Append(ctx, proof, route, "reply-proof-key", valid); err != nil || receipt.Envelope != valid {
		t.Fatal("valid initial reply was not transactionally accepted", err)
	}
	if row, err := sender.ReadWorldReplyContext(ctx, ref, route, valid.ID()); err != nil || row != original {
		t.Fatal("positive control did not resolve authorized original", err)
	}
	changed := makeReply("reply-proof-different-target", valid.ID())
	if receipt, err := sender.Append(ctx, proof, route, "reply-proof-key", changed); !errors.Is(err, ErrConflict) || receipt.Envelope.ID() != (message.ID{}) {
		t.Fatal("changed visible target did not conflict with the original command", err)
	}
	rejected := makeReply("reply-proof-race-denied", original.ID())
	hook.beforeWrite = func(call context.Context) { set(call, 3, false) }
	if receipt, err := sender.Append(ctx, proof, route, "reply-proof-race", rejected); !errors.Is(err, identity.ErrUnauthenticated) || receipt.Envelope.ID() != (message.ID{}) {
		t.Fatal("history grant changed before transaction did not conceal reply acceptance", err)
	}
	pk, pending := protectedWorldAddresses(route.Tenant(), rejected.ID())
	reads := []map[string]types.AttributeValue{
		{"pk": str(pk), "sk": str(messageSK)},
		{"pk": str(pending), "sk": str(outboxSK)},
	}
	for _, key := range reads {
		if row, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &messages, Key: key, ConsistentRead: aws.Bool(true)}); err != nil || row == nil || len(row.Item) != 0 {
			t.Fatal("rejected reply left a canonical message or intent", err)
		}
	}
	set(ctx, 4, true)
	hook.afterReplyGet = func(call context.Context) { set(call, 5, false) }
	if row, err := sender.ReadWorldReplyContext(ctx, ref, route, valid.ID()); !errors.Is(err, history.ErrNotFound) || row != (message.Envelope{}) {
		t.Fatal("revocation ordered after reply discovery still disclosed original content", err)
	}
	t.Log("World reply storage fenced changed targets and both authority interleavings before write and before context disclosure")
}

type ownedSnapshotRevocationFixture struct {
	*dynamodb.Client
	afterHydrate func(context.Context)
}

func (f *ownedSnapshotRevocationFixture) BatchGetItem(ctx context.Context, in *dynamodb.BatchGetItemInput,
	opts ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	result, err := f.Client.BatchGetItem(ctx, in, opts...)
	if err == nil && f.afterHydrate != nil {
		f.afterHydrate(ctx)
	}
	return result, err
}
