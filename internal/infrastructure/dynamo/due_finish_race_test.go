package dynamo

import (
	"maps"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

func TestScheduledFinishCompetingAckAndRetryAtSameMarkerKey(t *testing.T) {
	const table = "chain-fixture"
	route := topicRoute(t, "tenant", "world", "shared")
	cfg := dueConfig{route.Tenant(), 7, 2}
	planner, err := newDuePlanner([32]byte{11}, []dueConfig{cfg})
	if err != nil {
		t.Fatal(err)
	}
	envelope := msg(t, "message", "immutable payload", 41)
	at := envelope.AcceptedAt()
	leaseDuration := 2 * time.Second
	expiry := at.Add(leaseDuration)
	now := at.Add(time.Second)
	check := func(q *dynamodb.TransactWriteItemsInput, e error) *dynamodb.TransactWriteItemsInput {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
		return q
	}
	accepted := check(planScheduledV2Append(planner, table, cfg, route, "actor", "once", envelope))
	claimed := check(planScheduledV2Claim(planner, table, cfg, scheduledPending{route, envelope.ID(), at, 0, 1}, "worker", at, leaseDuration))
	fence := scheduledRetryFence{route, envelope.ID(), "worker", 1, 2, expiry}
	ack := check(planScheduledV2Acknowledge(planner, table, cfg, fence, now))
	retry := check(planScheduledV2Retry(planner, table, cfg, fence, now, expiry.Sub(now)))
	// Retrying precisely at old expiry preserves the physical marker key.
	// 新重试时间与旧租约到期时间相同，实际标记键不变。
	if len(ack.TransactItems) != 2 || len(retry.TransactItems) != 2 ||
		keyOf(ack.TransactItems[1].Delete.Key) != keyOf(retry.TransactItems[1].Update.Key) ||
		aws.ToString(ack.ClientRequestToken) == aws.ToString(retry.ClientRequestToken) {
		t.Fatal("fixture did not exercise a contested in-place marker")
	}
	markerKey := keyOf(ack.TransactItems[1].Delete.Key)
	jobKey := keyOf(accepted.TransactItems[1].Put.Item)
	receiptKey := keyOf(accepted.TransactItems[2].Put.Item)
	for _, test := range []struct {
		name         string
		first, other *dynamodb.TransactWriteItemsInput
		state        string
		marker       bool
	}{{"ack-then-retry", ack, retry, "published", false}, {"retry-then-ack", retry, ack, "pending", true}} {
		t.Run(test.name, func(t *testing.T) {
			rows := chainRows{}
			for _, q := range []*dynamodb.TransactWriteItemsInput{accepted, claimed, test.first} {
				if err := rows.commit(t, q); err != nil {
					t.Fatal(err)
				}
			}
			snapshot := maps.Clone(rows)
			// The winner's response is discarded; no provider token-cache behavior is modeled.
			// 丢弃胜出事务的响应，不模拟服务商令牌缓存。
			if err := rows.commit(t, test.other); err != errContractPredicate || !reflect.DeepEqual(rows, snapshot) {
				t.Fatalf("losing competing finish mutated state: %v", err)
			}
			if err := rows.commit(t, test.first); err != errContractPredicate || !reflect.DeepEqual(rows, snapshot) {
				t.Fatalf("lost-response replay applied a second finish: %v", err)
			}
			job := rows[jobKey]
			if getString(job, "state") != test.state || !reflect.DeepEqual(job[dueMarkerRevisionField], dueMarkerRevision(3)) ||
				job["lease_expires_ns"] != nil || job["lease_owner"] != nil {
				t.Fatal("competing finishes did not leave exactly one authoritative transition")
			}
			marker := rows[markerKey]
			if test.marker && (marker == nil || !reflect.DeepEqual(marker[dueMarkerRevisionField], dueMarkerRevision(3))) ||
				!test.marker && marker != nil {
				t.Fatal("stale ACK deleted the new in-place marker or stale retry recreated the terminal marker")
			}

			// A new acceptance candidate must not disturb the finished job or its original receipt.
			// 新接收候选不得影响已完成任务或原始回执。
			candidate := msg(t, "unused", "immutable payload", 42)
			duplicate := check(planScheduledV2Append(planner, table, cfg, route, "actor", "once", candidate))
			if err := rows.commit(t, duplicate); err != errContractPredicate || !reflect.DeepEqual(rows, snapshot) {
				t.Fatalf("logical replay modified completion state: %v", err)
			}
			row := rows[receiptKey]
			receipt, err := replay(row, route, receiptKey[0], getString(duplicate.TransactItems[2].Put.Item, "intent"), candidate.Body())
			if err != nil || receipt.Envelope != envelope {
				t.Fatalf("accepted receipt lost after competing completion: %v", err)
			}
		})
	}
}
