package dynamo

import (
	"context"
	"errors"
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

const (
	fixtureProfileLegacy  = "fixture-legacy-v1"
	fixtureProfileHistory = "fixture-history-v1"
)

type fixtureWriteProfile struct {
	id    string
	epoch uint32
}

// fixtureWriterEpoch is a private proof for cooperating writers. The stock
// Repository.Append has only three conditional item puts and has no route
// mode check. This is not a switch for existing binaries, provider IAM, or
// a production coverage manifest.
// fixtureWriterEpoch 仅验证配合此协议的测试写入方。现有 Repository.Append
// 只有三项条件写入，没有路由模式校验。本结构不是旧二进制开关、IAM 或生产覆盖清单。
type fixtureWriterEpoch struct {
	*dynamodb.Client
	t         *testing.T
	table     string
	scope     channel.WorldChannelKey
	profile   fixtureWriteProfile
	candidate message.Envelope
	sent      *dynamodb.TransactWriteItemsInput
	writeErr  error
}

func (w *fixtureWriterEpoch) key() map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": str("FIXTURE#TENANT#" + w.scope.Tenant().String() + "#WORLD#" + w.scope.World().String() + "#CHANNEL#" + w.scope.Channel().String()),
		"sk": str("WRITER-EPOCH"),
	}
}

func (w *fixtureWriterEpoch) match() (string, map[string]string, map[string]types.AttributeValue) {
	return "#t = :t AND #w = :w AND #c = :c AND #profile = :profile AND #epoch = :epoch",
		map[string]string{"#t": "tenant", "#w": "world", "#c": "channel", "#profile": "fixture_write_profile", "#epoch": "fixture_write_epoch"},
		map[string]types.AttributeValue{":t": str(w.scope.Tenant().String()), ":w": str(w.scope.World().String()),
			":c": str(w.scope.Channel().String()), ":profile": str(w.profile.id), ":epoch": number(int64(w.profile.epoch))}
}

func (w *fixtureWriterEpoch) TransactWriteItems(ctx context.Context, old *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	w.t.Helper()
	if len(old.TransactItems) != 3 || aws.ToString(old.ClientRequestToken) == "" ||
		(w.profile.id != fixtureProfileLegacy && w.profile.id != fixtureProfileHistory) || w.profile.epoch == 0 {
		w.t.Fatal("unexpected fixture writer input")
	}
	condition, names, values := w.match()
	req := *old
	req.TransactItems = []types.TransactWriteItem{{ConditionCheck: &types.ConditionCheck{
		TableName: &w.table, Key: w.key(), ConditionExpression: &condition, ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureNone,
	}}}
	for i, sk := range []string{messageSK, outboxSK, receiptSK} {
		put := old.TransactItems[i].Put
		if put == nil || aws.ToString(put.TableName) != w.table ||
			getString(put.Item, "sk") != sk || getString(put.Item, "message_id") != w.candidate.ID().String() ||
			getString(put.Item, "tenant") != w.scope.Tenant().String() ||
			getString(put.Item, "world") != w.scope.World().String() ||
			getString(put.Item, "channel") != w.scope.Channel().String() {
			w.t.Fatal("legacy request scope differs from the approved fixture writer")
		}
		if sk == receiptSK {
			tagged := *put
			tagged.Item = make(map[string]types.AttributeValue, len(put.Item)+2)
			for k, v := range put.Item {
				tagged.Item[k] = v
			}
			tagged.Item["fixture_write_profile"] = str(w.profile.id)
			tagged.Item["fixture_write_epoch"] = number(int64(w.profile.epoch))
			put = &tagged
		}
		req.TransactItems = append(req.TransactItems, types.TransactWriteItem{Put: put})
	}
	if w.profile.id == fixtureProfileHistory {
		layout := HistoryLayout{Route: w.scope, Epoch: w.profile.epoch, Shards: 1}
		leg, err := PlanHistoryPointerPut(w.table, layout, w.scope, w.profile.epoch, w.candidate)
		if err != nil {
			w.t.Fatal(err)
		}
		req.TransactItems = append(req.TransactItems, leg)
	}
	// Version transport identity, not the logical receipt scope or digest.
	// 对传输标识分版本，不修改逻辑回执作用域或摘要。
	req.ClientRequestToken = aws.String(hash("local-fenced-history-cutover-v1", aws.ToString(old.ClientRequestToken),
		w.profile.id, strconv.FormatUint(uint64(w.profile.epoch), 10))[:36])
	w.sent = &req
	out, err := w.Client.TransactWriteItems(ctx, &req, opts...)
	w.writeErr = err
	return out, err
}

func TestDynamoDBLocalWorldHistoryWriterEpochCutover(t *testing.T) {
	if os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires the pinned DynamoDB Local launcher")
	}
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Second)
	defer cancel()
	table := localfixture.Table(t, ctx, client)
	route := topicRoute(t, "tenant", "world", "history")
	legacy := &fixtureWriterEpoch{Client: client, t: t, table: table, scope: route, profile: fixtureWriteProfile{fixtureProfileLegacy, 1}}
	history := &fixtureWriterEpoch{Client: client, t: t, table: table, scope: route, profile: fixtureWriteProfile{fixtureProfileHistory, 2}}
	oldCondition, fields, oldValues := legacy.match()
	initial := legacy.key()
	for _, v := range []string{"t", "w", "c", "profile", "epoch"} {
		initial[fields["#"+v]] = oldValues[":"+v]
	}
	if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: initial,
		ConditionExpression: aws.String("attribute_not_exists(pk)")}); err != nil {
		t.Fatal(err)
	}
	oldRepo, err := NewRepository(legacy, table)
	if err != nil {
		t.Fatal(err)
	}
	newRepo, err := NewRepository(history, table)
	if err != nil {
		t.Fatal(err)
	}
	get := func(row map[string]types.AttributeValue) map[string]types.AttributeValue {
		t.Helper()
		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{"pk": row["pk"], "sk": row["sk"]}})
		if err != nil {
			t.Fatal(err)
		}
		return out.Item
	}
	condFailed := func(writer *fixtureWriterEpoch, index, legs int) {
		t.Helper()
		var canceled *types.TransactionCanceledException
		if writer.sent == nil || len(writer.sent.TransactItems) != legs || !errors.As(writer.writeErr, &canceled) ||
			len(canceled.CancellationReasons) != legs || aws.ToString(canceled.CancellationReasons[index].Code) != "ConditionalCheckFailed" {
			t.Fatalf("transaction did not reject requested condition leg %d of %d", index, legs)
		}
	}
	noRows := func(writer *fixtureWriterEpoch, except int) {
		t.Helper()
		for i, p := range writer.sent.TransactItems {
			if p.Put != nil && i != except && len(get(p.Put.Item)) != 0 {
				t.Fatalf("conditional failure left row at leg %d", i)
			}
		}
	}
	legacy.candidate = msg(t, "legacy-before", "legacy-body", 100)
	if r, e := oldRepo.Append(ctx, route, "actor", "legacy-once", legacy.candidate); e != nil || r.Envelope != legacy.candidate {
		t.Fatalf("legacy fenced append: %v", e)
	}
	legacyReceipt := get(legacy.sent.TransactItems[3].Put.Item)
	if getString(legacyReceipt, "fixture_write_profile") != fixtureProfileLegacy ||
		!reflect.DeepEqual(legacyReceipt["fixture_write_epoch"], number(1)) {
		t.Fatal("original legacy receipt has no immutable legacy profile")
	}

	// Advance mode and epoch together on this exact known route.
	// 在此确切已知路由上同时推进模式与代次。
	oldValues[":newProfile"], oldValues[":newEpoch"] = str(fixtureProfileHistory), number(2)
	update := &dynamodb.UpdateItemInput{TableName: &table, Key: legacy.key(), ConditionExpression: &oldCondition,
		UpdateExpression:         aws.String("SET #profile = :newProfile, #epoch = :newEpoch"),
		ExpressionAttributeNames: fields, ExpressionAttributeValues: oldValues}
	if _, err := client.UpdateItem(ctx, update); err != nil {
		t.Fatal(err)
	}
	if _, err := client.UpdateItem(ctx, update); err == nil {
		t.Fatal("stale cutover compare succeeded")
	}
	state := get(legacy.key())
	if getString(state, "fixture_write_profile") != fixtureProfileHistory || !reflect.DeepEqual(state["fixture_write_epoch"], number(2)) {
		t.Fatal("new exact fence was not installed")
	}

	original := legacy.candidate
	legacy.candidate = msg(t, "legacy-stale", "must not write", 101)
	if result, err := oldRepo.Append(ctx, route, "actor", "fresh-old", legacy.candidate); err == nil || result != (Receipt{}) {
		t.Fatal("retired cooperating writer committed")
	}
	condFailed(legacy, 0, 4)
	noRows(legacy, -1)

	history.candidate = msg(t, "no-backfill", original.Body(), 102)
	if result, err := newRepo.Append(ctx, route, "actor", "legacy-once", history.candidate); err != nil || result != (Receipt{Route: route, Envelope: original}) {
		t.Fatalf("legacy receipt replay changed: %v", err)
	}
	condFailed(history, 3, 5)
	noRows(history, 3)
	if !reflect.DeepEqual(get(legacyReceipt), legacyReceipt) {
		t.Fatal("cross-mode replay rewrote the original historical receipt")
	}

	history.candidate = msg(t, "history-after", "new profile", 103)
	if result, err := newRepo.Append(ctx, route, "actor", "history-once", history.candidate); err != nil || result.Envelope != history.candidate {
		t.Fatalf("current writer did not commit: %v", err)
	}
	newOriginal := history.candidate
	for i, p := range history.sent.TransactItems {
		if p.Put != nil && !reflect.DeepEqual(get(p.Put.Item), p.Put.Item) {
			t.Fatalf("current writer missing immutable leg %d", i)
		}
	}
	currentReceipt := get(history.sent.TransactItems[3].Put.Item)
	if getString(currentReceipt, "fixture_write_profile") != fixtureProfileHistory ||
		!reflect.DeepEqual(currentReceipt["fixture_write_epoch"], number(2)) {
		t.Fatal("current receipt did not preserve the epoch/profile")
	}
	history.candidate = msg(t, "another-no-insert", newOriginal.Body(), 104)
	if result, err := newRepo.Append(ctx, route, "actor", "history-once", history.candidate); err != nil || result.Envelope != newOriginal {
		t.Fatalf("history receipt replay changed: %v", err)
	}
	condFailed(history, 3, 5)
	noRows(history, 3)
	if !reflect.DeepEqual(get(currentReceipt), currentReceipt) {
		t.Fatal("same profile replay replaced immutable receipt")
	}

	reader, err := NewHistoryReader(client, table)
	if err != nil {
		t.Fatal(err)
	}
	at := newOriginal.AcceptedAt()
	rows, err := reader.Candidates(ctx, HistoryLayout{Route: route, Epoch: 2, Shards: 1},
		HistoryWindow{From: original.AcceptedAt(), Through: at.Add(time.Second)}, HistoryAnchor{}, 2)
	if err != nil || !reflect.DeepEqual(rows, []HistoryCandidate{{newOriginal.ID(), at}}) {
		t.Fatalf("epoch view should see only the new qualifying pointer: %v", err)
	}
}
