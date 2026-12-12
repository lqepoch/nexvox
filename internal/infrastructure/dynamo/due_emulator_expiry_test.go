package dynamo

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

// This exercises transaction conditions against DynamoDB Local with a fixed
// caller clock. It never starts a dispatch owner, broker, or provider clock.
// 此测试以固定调用方时钟验证 DynamoDB Local 事务条件，不启动调度所有者、代理或供应商时钟。
func TestDynamoDBLocalScheduledExpiredLeaseAndExhaustion(t *testing.T) {
	if os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("run the pinned DynamoDB Local fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	table := localfixture.Table(t, ctx, client)
	route := topicRoute(t, "tenant", "world", "fixture")
	c := dueConfig{route.Tenant(), 1, 1}
	p, err := newDuePlanner([32]byte{1}, []dueConfig{c})
	if err != nil {
		t.Fatal(err)
	}
	e := msg(t, "expiry-chain", "synthetic", 100)
	at := e.AcceptedAt()
	const duration = time.Second
	commit := func(req *dynamodb.TransactWriteItemsInput, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if _, err = client.TransactWriteItems(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	get := func(row chainRow) chainRow {
		t.Helper()
		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: &table, ConsistentRead: aws.Bool(true), Key: chainRow{"pk": row["pk"], "sk": row["sk"]},
		})
		if err != nil {
			t.Fatal(err)
		}
		return out.Item
	}
	exact := func(label string, row, expected chainRow) {
		t.Helper()
		if !reflect.DeepEqual(row, expected) {
			t.Fatalf("unexpected full row for %s", label)
		}
	}
	denyStale := func(f scheduledRetryFence, expectedJob chainRow) {
		t.Helper()
		// Use a prior instant that satisfies the old lease time predicate.
		// The current row's owner/generation/state must still reject it.
		// 采用符合旧租约时间条件的时刻，仍须由当前的所有者、代次或状态拒绝。
		ack, err := planScheduledV2Acknowledge(p, table, c, f, f.expires.Add(-time.Nanosecond))
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.TransactWriteItems(ctx, ack)
		var canceled *types.TransactionCanceledException
		if !errors.As(err, &canceled) || len(canceled.CancellationReasons) != 2 ||
			aws.ToString(canceled.CancellationReasons[0].Code) != "ConditionalCheckFailed" {
			t.Fatalf("stale ACK did not lose on the job condition: %v", err)
		}
		exact("unchanged current job after stale ACK", get(expectedJob), expectedJob)
	}

	accept, err := planScheduledV2Append(p, table, c, route, "actor", "expiry-retry-key", e)
	commit(accept, err)
	claim, err := planScheduledV2Claim(p, table, c, scheduledPending{route, e.ID(), at, 0, 1}, "owner-1", at, duration)
	commit(claim, err)
	job := maps.Clone(accept.TransactItems[1].Put.Item)
	job["state"], job["lease_owner"], job["lease_generation"], job["lease_expires_ns"] = str("leased"), str("owner-1"), number(1), number(at.Add(duration).UnixNano())
	job[dueMarkerRevisionField] = dueMarkerRevision(2)
	delete(job, "lease_due_ns")
	exact("initial scheduled lease", get(job), job)
	if len(get(accept.TransactItems[3].Put.Item)) != 0 {
		t.Fatal("initial due marker survived claim")
	}
	marker := claim.TransactItems[2].Put.Item
	exact("initial expiry marker", get(marker), marker)
	fence := scheduledRetryFence{route, e.ID(), "owner-1", 1, 2, at.Add(duration)}
	for fence.generation < maxLeaseAttempts {
		owner := fmt.Sprintf("owner-%d", fence.generation+1)
		if request, err := planScheduledV2Expire(p, table, c, fence, fence.expires.Add(-time.Nanosecond), owner, duration); request != nil || err != errDuePlan {
			t.Fatal("before-expiry request unexpectedly planned")
		}
		oldMarker := marker
		expiry := fence.expires
		reclaim, err := planScheduledV2Expire(p, table, c, fence, expiry, owner, duration)
		commit(reclaim, err)
		next := scheduledRetryFence{route, e.ID(), owner, fence.generation + 1, fence.revision + 1, expiry.Add(duration)}
		job["lease_owner"], job["lease_generation"], job["lease_expires_ns"] = str(next.owner), number(next.generation), number(next.expires.UnixNano())
		job[dueMarkerRevisionField] = dueMarkerRevision(next.revision)
		marker = reclaim.TransactItems[2].Put.Item
		exact("current reclaimed job", get(job), job)
		if len(get(oldMarker)) != 0 {
			t.Fatal("expired lease left a stale marker")
		}
		exact("current expiry marker", get(marker), marker)
		denyStale(fence, job)
		exact("new marker after stale old ACK", get(marker), marker)
		fence = next
	}

	if request, err := planScheduledV2Expire(p, table, c, fence, fence.expires.Add(-time.Nanosecond), "", 0); request != nil || err != errDuePlan {
		t.Fatal("final exhaustion planned before exact expiry")
	}
	terminal, err := planScheduledV2Expire(p, table, c, fence, fence.expires, "", 0)
	commit(terminal, err)
	job["state"], job[dueMarkerRevisionField] = str("exhausted"), dueMarkerRevision(fence.revision+1)
	delete(job, "lease_owner")
	delete(job, "lease_expires_ns")
	exact("exhausted scheduled job", get(job), job)
	denyStale(fence, job)
	if len(get(marker)) != 0 {
		t.Fatal("terminal transition retained final expiry marker")
	}
	for _, leg := range []int{0, 2} {
		row := accept.TransactItems[leg].Put.Item
		exact("immutable acceptance data", get(row), row)
	}
	reader, err := newDueReader(client, p, table)
	if err != nil {
		t.Fatal(err)
	}
	pages, _, err := reader.readTurn(ctx, 0, 1, fence.expires, 1, nil)
	if err != nil || len(pages) != 1 || len(pages[0].hints) != 0 {
		t.Fatalf("canonical lane still has a due hint after exhaustion: %v", err)
	}
}
