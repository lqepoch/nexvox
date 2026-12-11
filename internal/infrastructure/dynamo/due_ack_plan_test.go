package dynamo

import (
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func TestScheduledAcknowledgeFencesFinalAttemptAndRemovesExpiryMarker(t *testing.T) {
	route := topicRoute(t, "tenant", "world", "shared")
	c := dueConfig{route.Tenant(), 71, 1}
	p, err := newDuePlanner([32]byte{1}, []dueConfig{c})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(7, 0)
	f := scheduledRetryFence{route, testDueID(t, "job"), "worker", maxLeaseAttempts, 12, now.Add(time.Second)}
	q, err := planScheduledV2Acknowledge(p, "fixture-table", c, f, now)
	if err != nil || len(q.TransactItems) != 2 {
		t.Fatalf("ACK must compose terminal job and marker DELETE only: %v", err)
	}
	job, marker := q.TransactItems[0].Update, q.TransactItems[1].Delete
	if job == nil || marker == nil || keyOf(job.Key) != ([2]string{"TENANT#tenant#OUTBOX#job", "OUTBOX"}) ||
		keyOf(marker.Key) != ([2]string{"TENANT#tenant#DUE#71#00", "0000000008000000000#job"}) ||
		aws.ToString(job.TableName) != "fixture-table" || aws.ToString(marker.TableName) != "fixture-table" ||
		job.ReturnValuesOnConditionCheckFailure != types.ReturnValuesOnConditionCheckFailureNone ||
		marker.ReturnValuesOnConditionCheckFailure != types.ReturnValuesOnConditionCheckFailureNone {
		t.Fatal("terminal transaction used wrong or overlapping namespace or exposed row")
	}
	const condition = "#schema = :schema AND #tenant = :tenant AND #message = :message AND #state = :leased AND #owner = :owner AND #generation = :generation AND #expires = :expires AND #expires > :now AND #world = :world AND #channel = :channel AND #rev = :rev AND #version = :version AND #shards = :shards AND #shard = :shard"
	if aws.ToString(job.ConditionExpression) != condition ||
		aws.ToString(job.UpdateExpression) != "SET #state = :target, #rev = :next REMOVE #owner, #expires, #due" ||
		aws.ToString(marker.ConditionExpression) != "#pk = :pk AND #sk = :sk AND #id = :id AND #rev = :before" {
		t.Fatal("lost exact lease or marker comparison")
	}
	val := job.ExpressionAttributeValues
	if getString(val, ":owner") != "worker" || getString(val, ":state") != "" || getString(val, ":leased") != "leased" ||
		getString(val, ":target") != "published" || getString(val, ":schema") != scheduledV2Schema ||
		!reflect.DeepEqual(val[":generation"], number(maxLeaseAttempts)) ||
		!reflect.DeepEqual(val[":expires"], number(f.expires.UnixNano())) ||
		!reflect.DeepEqual(val[":now"], number(now.UnixNano())) ||
		!reflect.DeepEqual(val[":rev"], marker.ExpressionAttributeValues[":before"]) ||
		!reflect.DeepEqual(val[":rev"], dueMarkerRevision(12)) ||
		!reflect.DeepEqual(val[":next"], dueMarkerRevision(13)) {
		t.Fatal("terminal update changed generation or did not share predecessor revision")
	}
}

func TestScheduledAcknowledgeDeterministicConcurrentPlanning(t *testing.T) {
	route := topicRoute(t, "tenant", "world", "shared")
	c := dueConfig{route.Tenant(), 71, 1}
	p, _ := newDuePlanner([32]byte{1}, []dueConfig{c})
	now := time.Unix(7, 0)
	f := scheduledRetryFence{route, testDueID(t, "job"), "worker", 2, 4, now.Add(time.Second)}
	reference, err := planScheduledV2Acknowledge(p, "fixture-table", c, f, now)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			q, err := planScheduledV2Acknowledge(p, "fixture-table", c, f, now)
			if err != nil || !reflect.DeepEqual(reference, q) {
				t.Error("same witness produced nondeterministic transaction")
			}
		})
	}
	wg.Wait()
	changed, err := planScheduledV2Acknowledge(p, "fixture-table", c, f, now.Add(time.Nanosecond))
	if err != nil || aws.ToString(changed.ClientRequestToken) == aws.ToString(reference.ClientRequestToken) {
		t.Fatal("distinct clock predicates shared a transport token")
	}
	retry, err := planScheduledV2Retry(p, "fixture-table", c, f, now, time.Second)
	if err != nil || aws.ToString(retry.ClientRequestToken) == aws.ToString(reference.ClientRequestToken) {
		t.Fatal("terminal ack and retry shared a transport token")
	}
}

func TestScheduledAcknowledgeRejectsInvalidLease(t *testing.T) {
	route := topicRoute(t, "tenant", "world", "shared")
	c := dueConfig{route.Tenant(), 71, 1}
	p, _ := newDuePlanner([32]byte{1}, []dueConfig{c})
	now := time.Unix(7, 0)
	for _, name := range []string{"expired", "too-long", "bad-owner", "zero-gen", "oversize-gen", "stale-rev", "overflow", "wrong-config", "foreign", "pre-epoch", "out-of-range-expiry"} {
		t.Run(name, func(t *testing.T) {
			config, clock := c, now
			f := scheduledRetryFence{route, testDueID(t, "job"), "worker", 2, 4, now.Add(time.Second)}
			switch name {
			case "expired":
				f.expires = now
			case "too-long":
				f.expires = now.Add(maxLeaseDuration + time.Nanosecond)
			case "bad-owner":
				f.owner = "bad/owner"
			case "zero-gen":
				f.generation = 0
			case "oversize-gen":
				f.generation = maxLeaseAttempts + 1
			case "stale-rev":
				f.revision = 2
			case "overflow":
				f.revision = ^uint64(0)
			case "wrong-config":
				config.version++
			case "foreign":
				config.tenant = testDueTenant(t, "other")
			case "pre-epoch":
				clock = time.Unix(0, 0)
				f.expires = clock.Add(time.Second)
			case "out-of-range-expiry":
				clock = time.Unix(0, dueMaxNanos)
				f.expires = clock.Add(time.Nanosecond)
			}
			if q, err := planScheduledV2Acknowledge(p, "fixture-table", config, f, clock); q != nil || err != errDuePlan {
				t.Fatal("invalid lease produced a terminal mutation")
			}
		})
	}
}
