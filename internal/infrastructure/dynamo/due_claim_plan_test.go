package dynamo

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func TestScheduledClaimConditionAndThreeExactKeys(t *testing.T) {
	route := topicRoute(t, "tenant", "world", "shared")
	c := dueConfig{route.Tenant(), 41, 1}
	p, err := newDuePlanner([32]byte{1}, []dueConfig{c})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(3, 0)
	for _, gen := range []int64{0, 2, 7} {
		revision := uint64(1)
		if gen > 0 {
			revision = uint64(gen) + 2
		}
		f := scheduledPending{route, testDueID(t, "job"), time.Unix(0, 0), gen, revision}
		q, err := planScheduledV2Claim(p, "fixture-table", c, f, "worker", now, time.Second)
		if err != nil || len(q.TransactItems) != 3 {
			t.Fatalf("claim must be one job update plus two distinct marker items: %v", err)
		}
		job, old, next := q.TransactItems[0].Update, q.TransactItems[1].Delete, q.TransactItems[2].Put
		if job == nil || old == nil || next == nil {
			t.Fatal("unexpected action types")
		}
		if keyOf(job.Key) != ([2]string{"TENANT#tenant#OUTBOX#job", "OUTBOX"}) ||
			keyOf(old.Key) != ([2]string{"TENANT#tenant#DUE#41#00", "0000000000000000000#job"}) ||
			keyOf(next.Item) != ([2]string{"TENANT#tenant#DUE#41#00", "0000000004000000000#job"}) ||
			job.ReturnValuesOnConditionCheckFailure != types.ReturnValuesOnConditionCheckFailureNone ||
			old.ReturnValuesOnConditionCheckFailure != types.ReturnValuesOnConditionCheckFailureNone ||
			next.ReturnValuesOnConditionCheckFailure != types.ReturnValuesOnConditionCheckFailureNone {
			t.Fatal("claim escaped exact namespace, due/expiry order, or return-mode fence")
		}
		compare := aws.ToString(job.ConditionExpression)
		wantClauses := []string{
			"#schema = :schema", "#tenant = :tenant", "#message = :message", "#world = :world", "#channel = :channel",
			"#state = :pending", "#rev = :rev", "#version = :version", "#shards = :shards", "#shard = :shard",
			"#due = :due", "#due <= :now", "attribute_not_exists(#owner)", "attribute_not_exists(#expires)",
		}
		generationClause := "attribute_not_exists(#generation)"
		if gen > 0 {
			generationClause = "#generation = :oldgen"
		}
		wantClauses = append(wantClauses, generationClause)
		if compare != strings.Join(wantClauses, " AND ") ||
			aws.ToString(job.UpdateExpression) != "SET #state = :leased, #owner = :owner, #expires = :expires, #generation = :newgen, #rev = :next REMOVE #due" {
			t.Fatal("claim did not compare every authoritative field and replace due state")
		}
		values := job.ExpressionAttributeValues
		if getString(values, ":owner") != "worker" || getString(values, ":schema") != scheduledV2Schema ||
			!reflect.DeepEqual(values[":newgen"], number(gen+1)) ||
			!reflect.DeepEqual(values[":now"], number(now.UnixNano())) ||
			!reflect.DeepEqual(values[":due"], number(0)) ||
			!reflect.DeepEqual(values[":expires"], number(now.Add(time.Second).UnixNano())) ||
			!reflect.DeepEqual(values[":rev"], dueMarkerRevision(revision)) ||
			!reflect.DeepEqual(values[":rev"], old.ExpressionAttributeValues[":before"]) ||
			!reflect.DeepEqual(values[":next"], next.Item[dueMarkerRevisionField]) ||
			(gen > 0 && !reflect.DeepEqual(values[":oldgen"], number(gen))) ||
			(gen == 0 && values[":oldgen"] != nil) {
			t.Fatal("claim mismatched persisted due/expiry or generation/revision fences")
		}
		again, err := planScheduledV2Claim(p, "fixture-table", c, f, "worker", now, time.Second)
		if err != nil || !reflect.DeepEqual(q, again) {
			t.Fatal("identical physical claim was not repeatable")
		}
		other, err := planScheduledV2Claim(p, "fixture-table", c, f, "other", now, time.Second)
		if err != nil || aws.ToString(q.ClientRequestToken) == aws.ToString(other.ClientRequestToken) {
			t.Fatal("distinct owner reused token")
		}
	}
}

func TestScheduledClaimRejectsStaleOrInvalidHintsBeforePlanning(t *testing.T) {
	route := topicRoute(t, "tenant", "world", "shared")
	c := dueConfig{route.Tenant(), 41, 1}
	p, _ := newDuePlanner([32]byte{1}, []dueConfig{c})
	at := time.Unix(10, 0)
	for _, name := range []string{"future-due", "negative-due", "expiry-overflow", "invalid-clock", "bad-owner", "foreign", "wrong-config", "last-attempt", "missing-revision", "old-revision", "initial-inconsistent", "revision-overflow", "zero-duration", "long-duration"} {
		t.Run(name, func(t *testing.T) {
			f := scheduledPending{route, testDueID(t, "job"), at, 2, 4}
			config, clock, owner, ttl := c, at, "worker", time.Second
			switch name {
			case "future-due":
				f.due = at.Add(time.Nanosecond)
			case "negative-due":
				f.due = time.Unix(-1, 0)
			case "expiry-overflow":
				clock = time.Unix(0, dueMaxNanos-1)
			case "invalid-clock":
				clock = time.Unix(0, 0)
				f.due = clock
			case "bad-owner":
				owner = "bad/owner"
			case "foreign":
				config.tenant = testDueTenant(t, "foreign")
			case "wrong-config":
				config.version++
			case "last-attempt":
				f.generation = maxLeaseAttempts
				f.revision = 20
			case "missing-revision":
				f.revision = 0
			case "old-revision":
				f.revision = 2
			case "initial-inconsistent":
				f.generation = 0
			case "revision-overflow":
				f.revision = ^uint64(0)
			case "zero-duration":
				ttl = 0
			case "long-duration":
				ttl = maxLeaseDuration + time.Nanosecond
			}
			if got, err := planScheduledV2Claim(p, "fixture-table", config, f, owner, clock, ttl); got != nil || err != errDuePlan {
				t.Fatal("invalid claim produced a transaction")
			}
		})
	}
}
