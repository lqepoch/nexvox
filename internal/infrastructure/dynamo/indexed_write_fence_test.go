package dynamo

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

func TestIndexedWriterPreservesLegacyRequestAndPinsShape(t *testing.T) {
	base, old := fixture(t)
	route := topicRoute(t, "tenant", "world", "history")
	e := msg(t, "fixture", "body", 10)
	if _, err := base.Append(t.Context(), route, "actor", "command", e); err != nil {
		t.Fatal(err)
	}
	c := &fenceCapture{}
	legacy, err := NewFencedLegacyRepository(c, "NexVox_Test", route, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Append(t.Context(), route, "actor", "command", e); err != nil {
		t.Fatal(err)
	}
	oldToken := aws.ToString(old.tx.ClientRequestToken)
	legacyToken := hash("nexvox-fenced-legacy-write-v1", oldToken, "TENANT#tenant#HISTORY-WRITER#WORLD#world#CHANNEL#history", "legacy-v1", "2")[:36]
	if aws.ToString(c.request.ClientRequestToken) != legacyToken || len(c.request.TransactItems) != 4 ||
		!reflect.DeepEqual(c.request.TransactItems[1:], old.tx.TransactItems) {
		t.Fatal("legacy request or provider token changed")
	}
	layout := HistoryLayout{Route: route, Epoch: 2, Shards: 1}
	writer, err := NewFencedWorldHistoryRepository(c, "NexVox_Test", layout)
	if err != nil {
		t.Fatal(err)
	}
	layout.Shards = 4
	if _, err := writer.Append(t.Context(), route, "actor", "command", e); err != nil {
		t.Fatal(err)
	}
	items := c.request.TransactItems
	token := aws.ToString(c.request.ClientRequestToken)
	if len(items) != 5 || !reflect.DeepEqual(items[1:3], old.tx.TransactItems[:2]) || token == legacyToken ||
		!reflect.DeepEqual(items[0].ConditionCheck.ExpressionAttributeValues[":sh"], number(1)) ||
		getString(items[0].ConditionCheck.ExpressionAttributeValues, ":p") != indexedWriterProfile {
		t.Fatal("indexed writer did not pin shape or stock source/outbox")
	}
	normalized := make(map[string]types.AttributeValue, len(items[3].Put.Item))
	for k, v := range items[3].Put.Item {
		if k != "write_profile" && k != "writer_epoch" {
			normalized[k] = v
		}
	}
	if !reflect.DeepEqual(normalized, old.tx.TransactItems[2].Put.Item) {
		t.Fatal("logical receipt changed")
	}
	writer, err = NewFencedWorldHistoryRepository(c, "NexVox_Test", layout)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Append(t.Context(), route, "actor", "command", e); err != nil || aws.ToString(c.request.ClientRequestToken) == token {
		t.Fatal("layout change reused SDK token")
	}
}

func TestDynamoDBLocalFencedWorldHistoryRepository(t *testing.T) {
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
	c := &fenceCapture{Client: client}
	route := topicRoute(t, "tenant", "world", "history")
	legacy, err := NewFencedLegacyRepository(c, table, route, 1)
	if err != nil {
		t.Fatal(err)
	}
	row := legacy.writeFence.key()
	row["schema"], row["tenant"], row["world"], row["channel"] = str(legacyWriterFenceSchema), str("tenant"), str("world"), str("history")
	row["write_profile"], row["writer_epoch"] = str(legacyWriterProfile), number(1)
	if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: row}); err != nil {
		t.Fatal(err)
	}
	get := func(item map[string]types.AttributeValue) map[string]types.AttributeValue {
		t.Helper()
		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, ConsistentRead: aws.Bool(true), Key: map[string]types.AttributeValue{"pk": item["pk"], "sk": item["sk"]}})
		if err != nil {
			t.Fatal(err)
		}
		return out.Item
	}
	previous := msg(t, "legacy", "legacy body", 10)
	if _, err := legacy.Append(ctx, route, "actor", "legacy-command", previous); err != nil {
		t.Fatal(err)
	}
	oldReceipt := get(c.request.TransactItems[3].Put.Item)
	if oldReceipt["write_profile"] != nil || oldReceipt["writer_epoch"] != nil {
		t.Fatal("legacy receipt acquired indexed fields")
	}
	// This operator belongs only to the disposable local fixture.
	// 此配置操作只属于一次性的本地夹具。
	if _, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: &table, Key: legacy.writeFence.key(),
		ConditionExpression: aws.String("#p = :old AND #e = :one"), UpdateExpression: aws.String("SET #p = :new, #e = :two, #sh = :sh"),
		ExpressionAttributeNames:  map[string]string{"#p": "write_profile", "#e": "writer_epoch", "#sh": "history_shards"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":old": str(legacyWriterProfile), ":one": number(1), ":new": str(indexedWriterProfile), ":two": number(2), ":sh": number(1)},
	}); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []HistoryLayout{{Route: route, Epoch: 1, Shards: 1}, {Route: route, Epoch: 2, Shards: 4}} {
		writer, err := NewFencedWorldHistoryRepository(c, table, bad)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := writer.Append(ctx, route, "actor", "refused", msg(t, "not-written", "does not commit", 11)); !errors.Is(err, ErrConflict) || got != (Receipt{}) {
			t.Fatalf("unexpected stale outcome: %v", err)
		}
		var canceled *types.TransactionCanceledException
		if !errors.As(c.rejected, &canceled) || len(canceled.CancellationReasons) != 5 ||
			aws.ToString(canceled.CancellationReasons[0].Code) != "ConditionalCheckFailed" {
			t.Fatal("unexpected reason for refusing old epoch or wrong shard count")
		}
		for _, item := range c.request.TransactItems[1:] {
			if len(get(item.Put.Item)) != 0 {
				t.Fatal("stale acceptance left partial state")
			}
		}
	}
	layout := HistoryLayout{Route: route, Epoch: 2, Shards: 1}
	writer, err := NewFencedWorldHistoryRepository(c, table, layout)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := writer.Append(ctx, route, "actor", "legacy-command", msg(t, "no-backfill", previous.Body(), 12)); err != nil ||
		got != (Receipt{Route: route, Envelope: previous}) {
		t.Fatalf("legacy replay changed: %v", err)
	}
	for _, i := range []int{1, 2, 4} {
		if len(get(c.request.TransactItems[i].Put.Item)) != 0 {
			t.Fatal("historical replay created new evidence")
		}
	}
	if !reflect.DeepEqual(get(oldReceipt), oldReceipt) {
		t.Fatal("legacy receipt mutated")
	}
	next := msg(t, "indexed", "indexed body", 13)
	if got, err := writer.Append(ctx, route, "actor", "indexed-command", next); err != nil || got != (Receipt{Route: route, Envelope: next}) {
		t.Fatalf("current indexed acceptance: %v", err)
	}
	items := c.request.TransactItems
	for _, item := range items[1:] {
		if !reflect.DeepEqual(get(item.Put.Item), item.Put.Item) {
			t.Fatal("expected four committed rows")
		}
	}
	saved := get(items[3].Put.Item)
	if getString(saved, "write_profile") != indexedWriterProfile || !reflect.DeepEqual(saved["writer_epoch"], number(2)) {
		t.Fatal("current receipt missing independent profile/epoch")
	}
	reader, err := NewHistoryReader(client, table)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := reader.Candidates(ctx, layout, HistoryWindow{From: previous.AcceptedAt(), Through: next.AcceptedAt()}, HistoryAnchor{}, 2)
	if err != nil || !reflect.DeepEqual(rows, []HistoryCandidate{{next.ID(), next.AcceptedAt()}}) {
		t.Fatalf("expected only the indexed candidate: %v", err)
	}
}
