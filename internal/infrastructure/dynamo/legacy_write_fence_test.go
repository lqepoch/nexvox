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
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

type fenceCapture struct {
	Client
	request       *dynamodb.TransactWriteItemsInput
	rejected      error
	writes, reads int
}

func (c *fenceCapture) TransactWriteItems(ctx context.Context, q *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	checkBudget(ctx, opts...)
	c.request = q
	c.writes++
	if c.Client == nil {
		return &dynamodb.TransactWriteItemsOutput{}, nil
	}
	out, err := c.Client.TransactWriteItems(ctx, q, opts...)
	c.rejected = err
	return out, err
}
func (c *fenceCapture) GetItem(ctx context.Context, q *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	checkBudget(ctx, opts...)
	c.reads++
	return c.Client.GetItem(ctx, q, opts...)
}

func TestFencedLegacyRequestLeavesDefaultAndReceiptUnchanged(t *testing.T) {
	legacy, base := fixture(t)
	route := topicRoute(t, "tenant", "world", "shared")
	e := msg(t, "fixture-id", "fixture-body", 10)
	if _, err := legacy.Append(t.Context(), route, "account", "command", e); err != nil {
		t.Fatal(err)
	}
	c := &fenceCapture{}
	candidate, err := NewFencedLegacyRepository(c, "NexVox_Test", route, 7)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := candidate.Append(t.Context(), route, "account", "command", e); err != nil {
		t.Fatal(err)
	}
	guard := c.request.TransactItems[0].ConditionCheck
	if len(c.request.TransactItems) != 4 || len(base.tx.TransactItems) != 3 ||
		!reflect.DeepEqual(c.request.TransactItems[1:], base.tx.TransactItems) || len(aws.ToString(c.request.ClientRequestToken)) != 36 ||
		aws.ToString(c.request.ClientRequestToken) == aws.ToString(base.tx.ClientRequestToken) ||
		guard == nil || aws.ToString(guard.TableName) != "NexVox_Test" ||
		!reflect.DeepEqual(guard.Key, map[string]types.AttributeValue{"pk": str("TENANT#tenant#HISTORY-WRITER#WORLD#world#CHANNEL#shared"), "sk": str("ROUTE-WRITER")}) ||
		!reflect.DeepEqual(guard.ExpressionAttributeValues, map[string]types.AttributeValue{":s": str(legacyWriterFenceSchema), ":t": str("tenant"), ":w": str("world"), ":c": str("shared"), ":p": str(legacyWriterProfile), ":e": number(7)}) ||
		guard.ReturnValuesOnConditionCheckFailure != types.ReturnValuesOnConditionCheckFailureNone {
		t.Fatal("explicit guard must be exact and preserve all three stock writes")
	}
	for _, f := range [][3]string{{"tenant", "other", "shared"}, {"foreign", "world", "shared"}, {"tenant", "world", "other"}} {
		if _, err := candidate.Append(t.Context(), topicRoute(t, f[0], f[1], f[2]), "account", "command", e); !errors.Is(err, ErrInvalid) {
			t.Fatalf("wrong route: %v", err)
		}
	}
	if c.writes != 1 || c.reads != 0 {
		t.Fatal("wrong route touched storage")
	}
	if r, err := NewFencedLegacyRepository(c, "NexVox_Test", route, 0); r != nil || !errors.Is(err, ErrInvalid) {
		t.Fatal("zero epoch accepted")
	}
	if r, err := NewFencedLegacyRepository(c, "NexVox_Test", channel.WorldChannelKey{}, 1); r != nil || !errors.Is(err, ErrInvalid) {
		t.Fatal("zero route accepted")
	}
}

func TestDynamoDBLocalFencedLegacyRepository(t *testing.T) {
	if os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires pinned DynamoDB Local")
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
	r, err := NewFencedLegacyRepository(c, table, route, 7)
	if err != nil {
		t.Fatal(err)
	}
	initial := r.legacyFence.key()
	initial["schema"], initial["tenant"], initial["world"], initial["channel"] = str(legacyWriterFenceSchema), str("tenant"), str("world"), str("history")
	initial["write_profile"], initial["writer_epoch"] = str(legacyWriterProfile), number(7)
	if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: initial}); err != nil {
		t.Fatal(err)
	}
	get := func(row map[string]types.AttributeValue) map[string]types.AttributeValue {
		t.Helper()
		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, ConsistentRead: aws.Bool(true), Key: map[string]types.AttributeValue{"pk": row["pk"], "sk": row["sk"]}})
		if err != nil {
			t.Fatal(err)
		}
		return out.Item
	}
	original := msg(t, "confirmed", "fixture-body", 10)
	got, err := r.Append(ctx, route, "account", "original-command", original)
	if err != nil || got != (Receipt{Route: route, Envelope: original}) || len(c.request.TransactItems) != 4 || c.reads != 0 {
		t.Fatalf("current acceptance not confirmed: %v", err)
	}
	originalReceipt := c.request.TransactItems[3].Put.Item
	if _, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: &table, Key: r.legacyFence.key(),
		ConditionExpression: aws.String("#e = :old"), UpdateExpression: aws.String("SET #e = :next"),
		ExpressionAttributeNames: map[string]string{"#e": "writer_epoch"}, ExpressionAttributeValues: map[string]types.AttributeValue{":old": number(7), ":next": number(8)},
	}); err != nil {
		t.Fatal(err)
	}
	stale, err := r.Append(ctx, route, "account", "fresh-stale", msg(t, "stale", "no commit", 11))
	var rejected *types.TransactionCanceledException
	if !errors.Is(err, ErrConflict) || stale != (Receipt{}) || !errors.As(c.rejected, &rejected) ||
		len(rejected.CancellationReasons) != 4 || aws.ToString(rejected.CancellationReasons[0].Code) != "ConditionalCheckFailed" {
		t.Fatal("stale writer without receipt failed to return the sanitized transaction conflict")
	}
	for _, item := range c.request.TransactItems[1:] {
		if len(get(item.Put.Item)) != 0 {
			t.Fatal("stale writer left partial writes")
		}
	}
	replay, err := r.Append(ctx, route, "account", "original-command", msg(t, "replay-alternate", original.Body(), 12))
	if err != nil || replay != got || c.reads != 2 {
		t.Fatalf("receipt-only historical replay changed: %v", err)
	}
	if len(get(c.request.TransactItems[1].Put.Item)) != 0 || len(get(c.request.TransactItems[2].Put.Item)) != 0 ||
		!reflect.DeepEqual(get(originalReceipt), originalReceipt) {
		t.Fatal("stale replay altered acceptance rows")
	}
}
