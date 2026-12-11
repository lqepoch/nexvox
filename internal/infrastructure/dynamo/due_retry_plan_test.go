package dynamo

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func TestScheduledRetryPlanFencesJobAndMovesExpiryMarker(t *testing.T) {
	route := topicRoute(t, "tenant", "world", "shared")
	c := dueConfig{route.Tenant(), 3, 4}
	p, err := newDuePlanner([32]byte{1}, []dueConfig{c})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1700000000, 0)
	f := scheduledRetryFence{route, testDueID(t, "job"), "worker", 2, 4, now.Add(10 * time.Second)}
	for _, delay := range []time.Duration{time.Second, 10 * time.Second, 11 * time.Second} {
		tx, err := planScheduledV2Retry(p, "fixture-table", c, f, now, delay)
		if err != nil {
			t.Fatal(err)
		}
		due := now.Add(delay)
		wantMarker, err := planDueMarkerTransition(p, "fixture-table", c, f.id, &dueMarkerPosition{f.expires, 4}, &dueMarkerPosition{due, 5})
		if err != nil || !reflect.DeepEqual(tx.TransactItems[1:], wantMarker) {
			t.Fatal("retry used wrong marker revision or position")
		}
		if len(tx.TransactItems) != 3 && !(delay == 10*time.Second && len(tx.TransactItems) == 2) {
			t.Fatal("incorrect same-key coalescing")
		}
		job := tx.TransactItems[0].Update
		pk, _ := OutboxLayoutV2.address(route.Tenant(), f.id)
		if aws.ToString(job.TableName) != "fixture-table" || getString(job.Key, "pk") != pk || getString(job.Key, "sk") != outboxSK ||
			job.ReturnValuesOnConditionCheckFailure != types.ReturnValuesOnConditionCheckFailureNone ||
			aws.ToString(job.UpdateExpression) != "SET #state = :target, #due = :due, #rev = :next REMOVE #owner, #expires" {
			t.Fatal("not a scoped retry update")
		}
		for _, predicate := range []string{
			"#schema = :schema", "#tenant = :tenant", "#message = :message", "#state = :leased", "#owner = :owner",
			"#generation = :generation", "#expires = :expires", "#expires > :now", "#world = :world", "#channel = :channel",
			"#rev = :rev", "#version = :version", "#shards = :shards", "#shard = :shard",
		} {
			if !strings.Contains(aws.ToString(job.ConditionExpression), predicate) {
				t.Fatalf("missing job predicate %s", predicate)
			}
		}
		values := job.ExpressionAttributeValues
		if getString(values, ":schema") != scheduledV2Schema || getString(values, ":owner") != "worker" ||
			getString(values, ":target") != "pending" || !reflect.DeepEqual(values[":generation"], number(2)) ||
			!reflect.DeepEqual(values[":expires"], number(f.expires.UnixNano())) || !reflect.DeepEqual(values[":now"], number(now.UnixNano())) ||
			!reflect.DeepEqual(values[":due"], number(due.UnixNano())) || !reflect.DeepEqual(values[":rev"], dueMarkerRevision(4)) ||
			!reflect.DeepEqual(values[":next"], dueMarkerRevision(5)) {
			t.Fatal("job and marker fences are not consistent")
		}
		repeat, err := planScheduledV2Retry(p, "fixture-table", c, f, now, delay)
		if err != nil || !reflect.DeepEqual(tx, repeat) {
			t.Fatal("exact retry plan changed between calls")
		}
		other, err := planScheduledV2Retry(p, "fixture-table", c, f, now.Add(time.Nanosecond), delay)
		if err != nil || aws.ToString(other.ClientRequestToken) == aws.ToString(tx.ClientRequestToken) {
			t.Fatal("changed clock reused exact physical token")
		}
	}
}

func TestScheduledRetryRejectsInvalidOrTerminalFence(t *testing.T) {
	route := topicRoute(t, "tenant", "world", "shared")
	c := dueConfig{route.Tenant(), 1, 1}
	p, _ := newDuePlanner([32]byte{1}, []dueConfig{c})
	now := time.Unix(1700000000, 0)
	base := scheduledRetryFence{route, testDueID(t, "job"), "worker", 2, 4, now.Add(time.Second)}
	for _, name := range []string{"expired", "future", "owner", "terminal", "zero-gen", "stale-revision", "overflow-revision", "zero-delay", "large-delay", "foreign", "unknown-config", "exceeds-nanos", "pre-epoch"} {
		t.Run(name, func(t *testing.T) {
			f, config, clock, delay := base, c, now, time.Second
			switch name {
			case "expired":
				f.expires = now
			case "future":
				f.expires = now.Add(maxLeaseDuration + time.Nanosecond)
			case "owner":
				f.owner = "bad/name"
			case "terminal":
				f.generation = maxLeaseAttempts
			case "zero-gen":
				f.generation = 0
			case "stale-revision":
				f.revision = 2
			case "overflow-revision":
				f.revision = ^uint64(0)
			case "zero-delay":
				delay = 0
			case "large-delay":
				delay = maxRetryDelay + time.Nanosecond
			case "foreign":
				config.tenant = testDueTenant(t, "foreign")
			case "unknown-config":
				config.version++
			case "exceeds-nanos":
				clock = time.Unix(0, dueMaxNanos-2)
				f.expires = time.Unix(0, dueMaxNanos-1)
			case "pre-epoch":
				clock = time.Unix(-1, 0)
				f.expires = time.Unix(0, 2)
			}
			if tx, err := planScheduledV2Retry(p, "fixture-table", config, f, clock, delay); tx != nil || err != errDuePlan {
				t.Fatal("invalid retry produced mutation actions")
			}
		})
	}
}
