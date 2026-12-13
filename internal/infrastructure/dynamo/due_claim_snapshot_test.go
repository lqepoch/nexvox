package dynamo

import (
	"context"
	"maps"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func TestDueClaimSnapshotComposesReaderAndAtomicClaim(t *testing.T) {
	t.Run("forward-clock", func(t *testing.T) {
		testDueClaimSnapshotChain(t, time.Millisecond)
	})
	t.Run("existing-writer-accepts-regressed-clock-retry", func(t *testing.T) {
		testDueClaimSnapshotChain(t, -time.Second)
	})
}

func testDueClaimSnapshotChain(t *testing.T, retryOffset time.Duration) {
	t.Helper()
	const table = "chain-fixture"
	route := topicRoute(t, "tenant", "world", "shared")
	c := dueConfig{route.Tenant(), 4, 1}
	p, err := newDuePlanner([32]byte{1}, []dueConfig{c})
	if err != nil {
		t.Fatal(err)
	}
	e := msg(t, "job", "synthetic", 100)
	initial, err := planScheduledV2Append(p, table, c, route, "actor", "key", e)
	if err != nil {
		t.Fatal(err)
	}
	rows := chainRows{}
	if err := rows.commit(t, initial); err != nil {
		t.Fatal(err)
	}
	jobKey := keyOf(initial.TransactItems[1].Put.Item)
	claim := func(now time.Time, g int64, rev uint64) *dynamodb.TransactWriteItemsInput {
		t.Helper()
		lane, key, err := p.markerKey(c, e.ID(), now)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := newDueReader(dueMockQuery(func(_ context.Context, in *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
			if getString(in.ExpressionAttributeValues, ":pk") != duePK(lane) {
				t.Fatal("wrong due scope")
			}
			return &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{rows[[2]string{duePK(lane), key}]}}, nil
		}), p, table)
		if err != nil {
			t.Fatal(err)
		}
		pages, _, err := reader.readTurn(t.Context(), 0, 1, now, 1, nil)
		if err != nil || len(pages) != 1 || len(pages[0].hints) != 1 {
			t.Fatalf("missing due hint: %v", err)
		}
		got, err := planScheduledV2ClaimFromSnapshot(p, table, pages[0].lane, route, pages[0].hints[0], rows[jobKey], "owner", now, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		replay, err := planScheduledV2ClaimFromSnapshot(p, table, pages[0].lane, route, pages[0].hints[0], rows[jobKey], "owner", now, time.Second)
		legacy, legacyErr := planScheduledV2Claim(p, table, c, scheduledPending{route, e.ID(), now, g, rev}, "owner", now, time.Second)
		update := got.TransactItems[0].Update
		if err != nil || legacyErr != nil || !reflect.DeepEqual(got, replay) ||
			*got.ClientRequestToken == *legacy.ClientRequestToken ||
			!reflect.DeepEqual(got.TransactItems[1:], legacy.TransactItems[1:]) ||
			getString(update.ExpressionAttributeValues, ":accepted") != e.AcceptedAt().Format(time.RFC3339Nano) ||
			update.ExpressionAttributeNames["#accepted"] != "accepted_at" {
			t.Fatal("snapshot claim lost exact-time fence, stable token, or marker transition")
		}
		if g > 0 {
			changed := maps.Clone(rows[jobKey])
			changed["accepted_at"] = str(e.AcceptedAt().Add(time.Nanosecond).Format(time.RFC3339Nano))
			other, err := planScheduledV2ClaimFromSnapshot(p, table, pages[0].lane, route, pages[0].hints[0], changed, "owner", now, time.Second)
			if err != nil || *other.ClientRequestToken == *got.ClientRequestToken {
				t.Fatal("changed canonical acceptance time reused the request token")
			}
		}
		return got
	}
	at := e.AcceptedAt()
	if err := rows.commit(t, claim(at, 0, 1)); err != nil {
		t.Fatal(err)
	}
	retryAt := at.Add(retryOffset)
	retry, err := planScheduledV2Retry(p, table, c, scheduledRetryFence{route, e.ID(), "owner", 1, 2, at.Add(time.Second)}, retryAt, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if err := rows.commit(t, retry); err != nil {
		t.Fatal(err)
	}
	if err := rows.commit(t, claim(retryAt.Add(time.Millisecond), 1, 3)); err != nil {
		t.Fatal(err)
	}
}

func TestDueClaimSnapshotRejectsCorruptScopeAndStaleHints(t *testing.T) {
	const table = "chain-fixture"
	route := topicRoute(t, "tenant", "world", "shared")
	c := dueConfig{route.Tenant(), 4, 2}
	p, _ := newDuePlanner([32]byte{1}, []dueConfig{c})
	e := msg(t, "job", "synthetic", 100)
	at := e.AcceptedAt()
	initial, err := planScheduledV2Append(p, table, c, route, "actor", "key", e)
	if err != nil {
		t.Fatal(err)
	}
	l, _, err := p.markerKey(c, e.ID(), at)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"stale-marker", "misdated-marker", "wrong-shard", "float-rev", "scope", "old-schema", "new-owner", "extra-body", "wrong-due", "wrong-generation", "missing-retry-revision", "unreachable-retry-revision", "wrong-epoch", "wrong-address", "then-not-due", "bad-accept"} {
		t.Run(name, func(t *testing.T) {
			h, lane, now := dueHint{id: e.ID(), when: at, revision: 1}, l, at
			row := maps.Clone(initial.TransactItems[1].Put.Item)
			switch name {
			case "stale-marker":
				h.revision++
			case "misdated-marker":
				h.when = h.when.Add(time.Nanosecond)
			case "wrong-shard":
				lane.shard ^= 1
			case "float-rev":
				row[dueMarkerRevisionField] = &types.AttributeValueMemberN{Value: "1.0"}
			case "scope":
				row["world"] = str("different")
			case "old-schema":
				row["schema"] = str(outboxV2Schema)
			case "new-owner":
				row["lease_owner"] = str("unexpected")
			case "extra-body":
				row["body"] = str("unexpected")
			case "wrong-due":
				row["lease_due_ns"] = number(at.UnixNano() + 1)
			case "wrong-generation":
				row["lease_generation"] = number(maxLeaseAttempts)
			case "missing-retry-revision":
				h.revision = 2
				row[dueMarkerRevisionField] = dueMarkerRevision(2)
				row["lease_generation"] = number(1)
			case "unreachable-retry-revision":
				h.revision = 6
				row[dueMarkerRevisionField] = dueMarkerRevision(6)
				row["lease_generation"] = number(2)
			case "wrong-epoch":
				row["schedule_version"] = number(99)
			case "wrong-address":
				row["pk"] = str("TENANT#foreign#OUTBOX#job")
			case "then-not-due":
				now = now.Add(-time.Nanosecond)
			case "bad-accept":
				row["accepted_at"] = str(at.Add(time.Second).Format(time.RFC3339Nano))
			}
			if got, err := planScheduledV2ClaimFromSnapshot(p, table, lane, route, h, row, "owner", now, time.Second); got != nil || err != errDuePlan {
				t.Fatalf("invalid snapshot produced a claim: %v", err)
			}
		})
	}
}
