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

// This executes dormant planner requests, not a worker, auth policy, or broker.
// 本测试执行未挂载计划生成的请求，不运行工作器、权限策略或消息中间件。
func TestDynamoDBLocalScheduledOutboxChain(t *testing.T) {
	if os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("run the pinned DynamoDB Local fixture")
	}
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	table := localfixture.Table(t, ctx, client)
	route := topicRoute(t, "tenant", "world", "fixture")
	c := dueConfig{route.Tenant(), 1, 1}
	p, err := newDuePlanner([32]byte{1}, []dueConfig{c})
	if err != nil {
		t.Fatal(err)
	}
	e := msg(t, "local-job", "synthetic", 100)
	at := e.AcceptedAt()
	initial, err := planScheduledV2Append(p, table, c, route, "actor", "once", e)
	if err != nil {
		t.Fatal(err)
	}
	commit := func(q *dynamodb.TransactWriteItemsInput, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.TransactWriteItems(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	deny := func(leg int, q *dynamodb.TransactWriteItemsInput, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.TransactWriteItems(ctx, q)
		var rejected *types.TransactionCanceledException
		if !errors.As(err, &rejected) {
			t.Fatalf("expected transaction condition failure: %v", err)
		}
		if len(rejected.CancellationReasons) != len(q.TransactItems) ||
			aws.ToString(rejected.CancellationReasons[leg].Code) != "ConditionalCheckFailed" {
			t.Fatalf("wrong condition failed on transaction leg %d: %v", leg, err)
		}
	}
	get := func(item chainRow) chainRow {
		t.Helper()
		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, ConsistentRead: aws.Bool(true), Key: chainRow{"pk": item["pk"], "sk": item["sk"]}})
		if err != nil {
			t.Fatal(err)
		}
		return out.Item
	}
	ensure := func(got, want chainRow) {
		t.Helper()
		if !reflect.DeepEqual(got, want) {
			t.Fatal("unexpected exact row state")
		}
	}
	commit(initial, nil)
	jobKey := initial.TransactItems[1].Put.Item
	receipt := initial.TransactItems[2].Put.Item
	marker := initial.TransactItems[3].Put.Item
	alternate := msg(t, "not-inserted", "synthetic", 101)
	changed, err := planScheduledV2Append(p, table, c, route, "actor", "once", alternate)
	if err != nil {
		t.Fatal(err)
	}
	deny(2, changed, nil)
	for _, leg := range []int{0, 1, 3} {
		if len(get(changed.TransactItems[leg].Put.Item)) != 0 {
			t.Fatal("failed logical replay left extra acceptance state")
		}
	}
	ensure(get(receipt), receipt)
	reader, err := newDueReader(client, p, table)
	if err != nil {
		t.Fatal(err)
	}
	claim := func(when time.Time, owner string, revision uint64) *dynamodb.TransactWriteItemsInput {
		t.Helper()
		pages, _, err := reader.readTurn(ctx, 0, 1, when, 1, nil)
		if err != nil || len(pages) != 1 || len(pages[0].hints) != 1 ||
			pages[0].hints[0] != (dueHint{id: e.ID(), when: when, revision: revision}) {
			t.Fatalf("wrong due page: %v", err)
		}
		q, err := planScheduledV2ClaimFromSnapshot(p, table, pages[0].lane, route, pages[0].hints[0], get(jobKey), owner, when, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		return q
	}
	commit(claim(at, "owner-a", 1), nil)
	staleClaim, err := planScheduledV2Claim(p, table, c, scheduledPending{route, e.ID(), at, 0, 1}, "owner-stale", at, time.Second)
	deny(0, staleClaim, err)
	if len(get(marker)) != 0 {
		t.Fatal("successful claim left initial marker visible")
	}
	oldFence := scheduledRetryFence{route, e.ID(), "owner-a", 1, 2, at.Add(time.Second)}
	retryAt, delay := at.Add(200*time.Millisecond), 300*time.Millisecond
	retry, err := planScheduledV2Retry(p, table, c, oldFence, retryAt, delay)
	if err != nil {
		t.Fatal(err)
	}
	oldMarkerKey, newMarker := retry.TransactItems[1].Delete.Key, retry.TransactItems[2].Put.Item
	originalMarker, oldJob := get(oldMarkerKey), get(jobKey)
	setMarkerRev := func(from, to uint64) {
		t.Helper()
		_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: &table, Key: oldMarkerKey,
			ConditionExpression: aws.String("#r = :from"), UpdateExpression: aws.String("SET #r = :to"),
			ExpressionAttributeNames:  map[string]string{"#r": dueMarkerRevisionField},
			ExpressionAttributeValues: chainRow{":from": dueMarkerRevision(from), ":to": dueMarkerRevision(to)}})
		if err != nil {
			t.Fatal(err)
		}
	}
	setMarkerRev(2, 1)
	corruptedMarker := get(oldMarkerKey)
	if getString(corruptedMarker, "message_id") != e.ID().String() ||
		!reflect.DeepEqual(corruptedMarker[dueMarkerRevisionField], dueMarkerRevision(1)) {
		t.Fatal("fixture did not observe the deliberately stale marker")
	}
	deny(1, retry, nil)
	ensure(get(jobKey), oldJob)
	ensure(get(oldMarkerKey), corruptedMarker)
	if len(get(newMarker)) != 0 {
		t.Fatal("marker condition allowed partial retry")
	}
	setMarkerRev(1, 2)
	ensure(get(oldMarkerKey), originalMarker)
	commit(retry, nil)
	if len(get(oldMarkerKey)) != 0 {
		t.Fatal("retry left stale expiry marker")
	}
	when := retryAt.Add(delay)
	commit(claim(when, "owner-b", 3), nil)
	staleAck, err := planScheduledV2Acknowledge(p, table, c, oldFence, when)
	deny(0, staleAck, err)
	finalFence := scheduledRetryFence{route, e.ID(), "owner-b", 2, 4, when.Add(time.Second)}
	commit(planScheduledV2Acknowledge(p, table, c, finalFence, when.Add(time.Nanosecond)))
	row := get(jobKey)
	if getString(row, "state") != "published" || !reflect.DeepEqual(row[dueMarkerRevisionField], dueMarkerRevision(5)) ||
		len(get(newMarker)) != 0 || row["lease_owner"] != nil {
		t.Fatal("wrong terminal row or retained retry marker")
	}
	finalKey, err := dueMarkerKey(p, c, e.ID(), finalFence.expires)
	if err != nil || len(get(finalKey)) != 0 {
		t.Fatal("terminal state left discoverable expiry marker")
	}
	ensure(get(receipt), receipt)
	message := initial.TransactItems[0].Put.Item
	ensure(get(message), message)
}
