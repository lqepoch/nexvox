package dynamo

import (
	"maps"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

func TestScheduledKnownLiveFinalFailureFencesTerminalExhaustion(t *testing.T) {
	const table = "chain-fixture"
	route := topicRoute(t, "tenant", "world", "shared")
	c := dueConfig{route.Tenant(), 4, 2}
	p, err := newDuePlanner([32]byte{5}, []dueConfig{c})
	if err != nil {
		t.Fatal(err)
	}
	e := msg(t, "job", "accepted immutable body", 31)
	rows := chainRows{}
	commit := func(tx *dynamodb.TransactWriteItemsInput, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if err := rows.commit(t, tx); err != nil {
			t.Fatal(err)
		}
	}
	accept, err := planScheduledV2Append(p, table, c, route, "actor", "once", e)
	commit(accept, err)
	msgKey, jobKey, receiptKey := keyOf(accept.TransactItems[0].Put.Item), keyOf(accept.TransactItems[1].Put.Item), keyOf(accept.TransactItems[2].Put.Item)
	at := e.AcceptedAt()
	revision := uint64(1)
	var f scheduledRetryFence
	for previous := int64(0); previous < maxLeaseAttempts; previous++ {
		commit(planScheduledV2Claim(p, table, c, scheduledPending{route, e.ID(), at, previous, revision}, "owner", at, time.Second))
		revision++
		f = scheduledRetryFence{route, e.ID(), "owner", previous + 1, revision, at.Add(time.Second)}
		if f.generation == maxLeaseAttempts {
			break
		}
		now := at.Add(100 * time.Millisecond)
		if _, err := planScheduledV2FinalFailure(p, table, c, f, now); err != errDuePlan {
			t.Fatal("non-final attempt can exhaust")
		}
		commit(planScheduledV2Retry(p, table, c, f, now, 100*time.Millisecond))
		at = now.Add(100 * time.Millisecond)
		revision++
	}
	if _, err := planScheduledV2FinalFailure(p, table, c, f, f.expires); err != errDuePlan {
		t.Fatal("live final exhaustion accepted at expiry")
	}
	now := f.expires.Add(-time.Nanosecond)
	exhausted, err := planScheduledV2FinalFailure(p, table, c, f, now)
	if err != nil {
		t.Fatal(err)
	}
	ack, err := planScheduledV2Acknowledge(p, table, c, f, now)
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToString(exhausted.ClientRequestToken) == aws.ToString(ack.ClientRequestToken) ||
		len(exhausted.TransactItems) != 2 || keyOf(exhausted.TransactItems[1].Delete.Key) != keyOf(ack.TransactItems[1].Delete.Key) {
		t.Fatal("opposite terminal outcomes share a request token or target different leases")
	}
	bad := maps.Clone(rows)
	markerKey := keyOf(exhausted.TransactItems[1].Delete.Key)
	bad[markerKey] = maps.Clone(bad[markerKey])
	bad[markerKey][dueMarkerRevisionField] = dueMarkerRevision(revision - 1)
	before := maps.Clone(bad)
	if err := bad.commit(t, exhausted); err != errContractPredicate || !reflect.DeepEqual(bad, before) {
		t.Fatal("corrupt marker permitted partial exhaustion")
	}
	for _, tc := range []struct {
		name, target  string
		winner, loser *dynamodb.TransactWriteItemsInput
	}{
		{"known-failure-first", "exhausted", exhausted, ack},
		{"ack-first", "published", ack, exhausted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := maps.Clone(rows)
			if err := r.commit(t, tc.winner); err != nil {
				t.Fatal(err)
			}
			after := maps.Clone(r)
			for _, tx := range []*dynamodb.TransactWriteItemsInput{tc.loser, tc.winner} {
				if err := r.commit(t, tx); err != errContractPredicate || !reflect.DeepEqual(r, after) {
					t.Fatal("competing outcome or replay changed terminal state")
				}
			}
			job := r[jobKey]
			if getString(job, "state") != tc.target || !reflect.DeepEqual(job[dueMarkerRevisionField], dueMarkerRevision(revision+1)) ||
				job["lease_owner"] != nil || job["lease_expires_ns"] != nil || len(r) != 3 || r[markerKey] != nil ||
				!reflect.DeepEqual(r[msgKey], rows[msgKey]) || !reflect.DeepEqual(r[receiptKey], rows[receiptKey]) {
				t.Fatal("terminal state did not retire marker while preserving acceptance")
			}
		})
	}
}

func TestScheduledLiveFinishInternalTargetIsClosed(t *testing.T) {
	route := topicRoute(t, "tenant", "world", "shared")
	cfg := dueConfig{route.Tenant(), 1, 1}
	p, err := newDuePlanner([32]byte{3}, []dueConfig{cfg})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1800000000, 0).UTC()
	f := scheduledRetryFence{route, testDueID(t, "job"), "owner", 1, 2, now.Add(time.Second)}
	for _, target := range []scheduledFinishTarget{0, 255, scheduledFinishExhausted} {
		if request, err := planScheduledV2LiveFinish(p, "chain-fixture", cfg, f, now, target); request != nil || err != errDuePlan {
			t.Fatalf("invalid or premature target %d produced a request: %v", target, err)
		}
	}
	ack, err := planScheduledV2Acknowledge(p, "chain-fixture", cfg, f, now)
	if err != nil {
		t.Fatal(err)
	}
	direct, err := planScheduledV2LiveFinish(p, "chain-fixture", cfg, f, now, scheduledFinishPublished)
	if err != nil || !reflect.DeepEqual(ack, direct) {
		t.Fatalf("valid ACK differs from published finish: %v", err)
	}
}
