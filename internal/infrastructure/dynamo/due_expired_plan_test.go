package dynamo

import (
	"maps"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

func TestScheduledExpiredLeaseReclaimAndExhaust(t *testing.T) {
	const table = "chain-fixture"
	route := topicRoute(t, "tenant", "world", "shared")
	cfg := dueConfig{route.Tenant(), 8, 2}
	p, err := newDuePlanner([32]byte{2}, []dueConfig{cfg})
	if err != nil {
		t.Fatal(err)
	}
	e := msg(t, "message", "payload", 41)
	at := e.AcceptedAt()
	rows := chainRows{}
	commit := func(q *dynamodb.TransactWriteItemsInput, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if err := rows.commit(t, q); err != nil {
			t.Fatal(err)
		}
	}
	reject := func(q *dynamodb.TransactWriteItemsInput, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		old := maps.Clone(rows)
		if rows.commit(t, q) != errContractPredicate || !reflect.DeepEqual(old, rows) {
			t.Fatal("failed stale transition changed rows")
		}
	}
	accept, err := planScheduledV2Append(p, table, cfg, route, "actor", "idem", e)
	commit(accept, err)
	jobKey, receiptKey := keyOf(accept.TransactItems[1].Put.Item), keyOf(accept.TransactItems[2].Put.Item)
	receipt := maps.Clone(rows[receiptKey])
	commit(planScheduledV2Claim(p, table, cfg, scheduledPending{route, e.ID(), at, 0, 1}, "old", at, time.Second))
	fence := scheduledRetryFence{route, e.ID(), "old", 1, 2, at.Add(time.Second)}
	if _, err := planScheduledV2Expire(p, table, cfg, fence, fence.expires.Add(-time.Nanosecond), "new", time.Second); err != errDuePlan {
		t.Fatal("allowed a reclaim before the expiry boundary")
	}
	for fence.generation < maxLeaseAttempts {
		next, err := planScheduledV2Expire(p, table, cfg, fence, fence.expires, "new", time.Second)
		if fence.generation == 1 {
			oldKey := keyOf(next.TransactItems[1].Delete.Key)
			good := rows[oldKey]
			wrong := maps.Clone(good)
			wrong[dueMarkerRevisionField] = dueMarkerRevision(1)
			rows[oldKey] = wrong
			reject(next, err)
			rows[oldKey] = good
		}
		commit(next, err)
		reject(next, err)
		reject(planScheduledV2Acknowledge(p, table, cfg, fence, fence.expires.Add(-time.Nanosecond)))
		fence = scheduledRetryFence{route, e.ID(), "new", fence.generation + 1, fence.revision + 1, fence.expires.Add(time.Second)}
	}
	if _, err := planScheduledV2Expire(p, table, cfg, fence, fence.expires, "overflow", time.Second); err != errDuePlan {
		t.Fatal("final expired attempt was reclaimable")
	}
	terminal, err := planScheduledV2Expire(p, table, cfg, fence, fence.expires, "", 0)
	commit(terminal, err)
	reject(terminal, err)
	reject(planScheduledV2Acknowledge(p, table, cfg, fence, fence.expires.Add(-time.Nanosecond)))
	job := rows[jobKey]
	if getString(job, "state") != "exhausted" || !reflect.DeepEqual(job[dueMarkerRevisionField], dueMarkerRevision(fence.revision+1)) ||
		!reflect.DeepEqual(job["lease_generation"], number(maxLeaseAttempts)) || len(rows) != 3 || job["lease_expires_ns"] != nil ||
		job["lease_owner"] != nil || !reflect.DeepEqual(receipt, rows[receiptKey]) {
		t.Fatal("terminal exhausted row, marker removal or immutable receipt is incorrect")
	}
}
