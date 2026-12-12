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

	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

// historyAppendWitness adds a fourth conditional leg only to the test's exact
// legacy Append request. It is not selectable by any application runtime.
// historyAppendWitness 仅给测试中的确切旧版 Append 请求增加第四个条件项，
// 应用运行时无法选择此测试适配器。
type historyAppendWitness struct {
	*dynamodb.Client
	t        *testing.T
	table    string
	layout   HistoryLayout
	next     message.Envelope
	sent     *dynamodb.TransactWriteItemsInput
	writeErr error
}

func (c *historyAppendWitness) TransactWriteItems(ctx context.Context, legacy *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	c.t.Helper()
	if len(legacy.TransactItems) != 3 || aws.ToString(legacy.ClientRequestToken) == "" {
		c.t.Fatal("expected the exact existing legacy acceptance transaction")
	}
	for i, sk := range []string{messageSK, outboxSK, receiptSK} {
		row := legacy.TransactItems[i].Put
		if row == nil || aws.ToString(row.TableName) != c.table ||
			getString(row.Item, "sk") != sk || getString(row.Item, "message_id") != c.next.ID().String() ||
			getString(row.Item, "tenant") != c.layout.Route.Tenant().String() ||
			getString(row.Item, "world") != c.layout.Route.World().String() ||
			getString(row.Item, "channel") != c.layout.Route.Channel().String() {
			c.t.Fatal("legacy transaction did not carry the fixture's exact scope and message")
		}
		stamp, err := time.Parse(time.RFC3339Nano, getString(row.Item, "accepted_at"))
		if err != nil || !stamp.Equal(c.next.AcceptedAt()) {
			c.t.Fatal("legacy acceptance timestamp mismatch")
		}
	}
	pointer, err := PlanHistoryPointerPut(c.table, c.layout, c.layout.Route, c.layout.Epoch, c.next)
	if err != nil {
		c.t.Fatal(err)
	}
	request := *legacy
	request.TransactItems = append(append([]types.TransactWriteItem{}, legacy.TransactItems...), pointer)
	// A four-leg request is not the legacy SDK token domain. The actual
	// Repository still owns logical intent, receipt keys and replay resolution.
	// 四项请求使用不同于旧请求的 SDK 令牌域。逻辑意图、回执键和重放仍由真实存储库处理。
	request.ClientRequestToken = aws.String(hash("local-history-pointer-witness-v1", aws.ToString(legacy.ClientRequestToken),
		getString(pointer.Put.Item, "pk"), getString(pointer.Put.Item, "sk"))[:36])
	c.sent = &request
	out, err := c.Client.TransactWriteItems(ctx, &request, opts...)
	c.writeErr = err
	return out, err
}

type historyReadWitness struct {
	*dynamodb.Client
	t                        *testing.T
	table                    string
	partition                string
	messageKeys              map[string]bool
	queryCount, hydrateCount int
}

func (c *historyReadWitness) Query(ctx context.Context, req *dynamodb.QueryInput, opts ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	c.t.Helper()
	c.queryCount++
	if aws.ToString(req.TableName) != c.table || !aws.ToBool(req.ConsistentRead) || aws.ToBool(req.ScanIndexForward) ||
		req.IndexName != nil || req.FilterExpression != nil || len(req.ExclusiveStartKey) != 0 ||
		getString(req.ExpressionAttributeValues, ":pk") != c.partition ||
		getString(req.ExpressionAttributeValues, ":lower") == "" || getString(req.ExpressionAttributeValues, ":upper") == "" {
		c.t.Fatal("expected a bounded strong exact-partition base query")
	}
	return c.Client.Query(ctx, req, opts...)
}

func (c *historyReadWitness) BatchGetItem(ctx context.Context, req *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	c.t.Helper()
	c.hydrateCount++
	table, ok := req.RequestItems[c.table]
	if !ok || len(req.RequestItems) != 1 || !aws.ToBool(table.ConsistentRead) || len(table.Keys) != len(c.messageKeys) {
		c.t.Fatal("expected one strong exact-key hydration request")
	}
	seen := make(map[string]bool, len(table.Keys))
	for _, row := range table.Keys {
		pk := getString(row, "pk")
		if len(row) != 2 || getString(row, "sk") != messageSK || !c.messageKeys[pk] || seen[pk] {
			c.t.Fatal("unexpected or repeated message key in hydration")
		}
		seen[pk] = true
	}
	return c.Client.BatchGetItem(ctx, req, opts...)
}

func TestDynamoDBLocalAtomicWorldHistoryPointer(t *testing.T) {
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
	layout := HistoryLayout{Route: route, Epoch: 1, Shards: 1}
	c := &historyAppendWitness{Client: client, t: t, table: table, layout: layout}
	repo, err := NewRepository(c, table)
	if err != nil {
		t.Fatal(err)
	}
	get := func(row map[string]types.AttributeValue) map[string]types.AttributeValue {
		t.Helper()
		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: &table, ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{"pk": row["pk"], "sk": row["sk"]},
		})
		if err != nil {
			t.Fatal(err)
		}
		return out.Item
	}
	leg := func(i int) map[string]types.AttributeValue { return c.sent.TransactItems[i].Put.Item }
	assertAllInserted := func() {
		t.Helper()
		for i := range c.sent.TransactItems {
			if !reflect.DeepEqual(get(leg(i)), leg(i)) {
				t.Fatalf("missing or changed transaction row %d", i)
			}
		}
	}
	denyLeg := func(i int) {
		t.Helper()
		var rejected *types.TransactionCanceledException
		if !errors.As(c.writeErr, &rejected) || len(rejected.CancellationReasons) != 4 ||
			aws.ToString(rejected.CancellationReasons[i].Code) != "ConditionalCheckFailed" {
			t.Fatalf("expected emulator condition rejection at transaction leg %d", i)
		}
	}
	appendMessage := func(key string, e message.Envelope) (Receipt, error) {
		t.Helper()
		c.next = e
		return repo.Append(ctx, route, "actor", key, e)
	}
	first := msg(t, "same-a", "original body", 100)
	second := msg(t, "same-b", "second body", 100)
	if receipt, err := appendMessage("first-command", first); err != nil || receipt != (Receipt{Route: route, Envelope: first}) {
		t.Fatalf("four-leg append not confirmed: %v", err)
	}
	assertAllInserted()
	originalReceipt, originalPointer := leg(2), leg(3)
	if replay, err := appendMessage("first-command", msg(t, "replay-alternate", first.Body(), 101)); err != nil ||
		replay != (Receipt{Route: route, Envelope: first}) {
		t.Fatalf("same intent did not reconcile exact committed receipt: %v", err)
	}
	denyLeg(2)
	for _, i := range []int{0, 1, 3} {
		if len(get(leg(i))) != 0 {
			t.Fatalf("logical replay left a second acceptance row at leg %d", i)
		}
	}
	if !reflect.DeepEqual(get(originalReceipt), originalReceipt) || !reflect.DeepEqual(get(originalPointer), originalPointer) {
		t.Fatal("logical replay changed the original receipt or pointer")
	}
	if _, err := appendMessage("second-command", second); err != nil {
		t.Fatal(err)
	}
	assertAllInserted()

	at := first.AcceptedAt()
	key, err := layout.Key(at, first.ID())
	if err != nil {
		t.Fatal(err)
	}
	read := &historyReadWitness{Client: client, t: t, table: table, partition: key.PartitionKey,
		messageKeys: map[string]bool{messagePartitionKey(route.Tenant(), first.ID()): true, messagePartitionKey(route.Tenant(), second.ID()): true}}
	reader, err := NewHistoryReader(read, table)
	if err != nil {
		t.Fatal(err)
	}
	bodyReader, err := NewHistoryHydrator(read, table)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := reader.Candidates(ctx, layout, HistoryWindow{From: at.Add(-time.Second), Through: at.Add(time.Second)}, HistoryAnchor{}, 2)
	if err != nil || !reflect.DeepEqual(rows, []HistoryCandidate{{second.ID(), at}, {first.ID(), at}}) {
		t.Fatalf("strong history order did not return exactly the committed pointers: %v", err)
	}
	bodies, err := bodyReader.Hydrate(ctx, route, rows)
	if err != nil || !reflect.DeepEqual(bodies, []message.Envelope{second, first}) || read.queryCount != 1 || read.hydrateCount != 1 {
		t.Fatalf("exact-key hydration did not return original ordered envelopes: %v", err)
	}

	collision := msg(t, "colliding-pointer", "must not commit", 110)
	pointer, err := PlanHistoryPointerPut(table, layout, route, layout.Epoch, collision)
	if err != nil {
		t.Fatal(err)
	}
	preseed := pointer.Put.Item
	preseed["fixture_collision_witness"] = str("keep")
	if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: preseed}); err != nil ||
		!reflect.DeepEqual(get(preseed), preseed) {
		t.Fatalf("could not establish colliding row: %v", err)
	}
	if got, err := appendMessage("fresh-collision", collision); err == nil || got != (Receipt{}) {
		t.Fatal("colliding pointer accepted the message")
	}
	denyLeg(3)
	for _, i := range []int{0, 1, 2} {
		if len(get(leg(i))) != 0 {
			t.Fatalf("pointer condition left a partial acceptance row at leg %d", i)
		}
	}
	if !reflect.DeepEqual(get(preseed), preseed) || !reflect.DeepEqual(get(originalPointer), originalPointer) ||
		!reflect.DeepEqual(get(originalReceipt), originalReceipt) {
		t.Fatal("collision changed preexisting immutable rows")
	}
}
