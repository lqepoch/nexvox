package dynamo

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/message"
)

func TestScheduledAppendKeepsExistingReceiptAndNewWireToken(t *testing.T) {
	const table = "fixture-table"
	route := topicRoute(t, "tenant", "world", "shared")
	c := dueConfig{route.Tenant(), 11, 4}
	next := dueConfig{route.Tenant(), 12, 8}
	p, err := newDuePlanner([32]byte{1}, []dueConfig{c, next})
	if err != nil {
		t.Fatal(err)
	}
	e := msg(t, "test-id", "private body", 100)
	in, err := planScheduledV2Append(p, table, c, route, "actor", "once", e)
	if err != nil || len(in.TransactItems) != 4 {
		t.Fatalf("missing four distinct puts: %v", err)
	}
	keys := map[[2]string]bool{}
	for _, a := range in.TransactItems {
		if a.Put == nil || aws.ToString(a.Put.TableName) != table || !strings.Contains(aws.ToString(a.Put.ConditionExpression), "attribute_not_exists") {
			t.Fatal("planned unguarded, wrong-table, or non-put action")
		}
		key := keyOf(a.Put.Item)
		if key[0] == "" || key[1] == "" || keys[key] {
			t.Fatal("transaction actions overlap")
		}
		keys[key] = true
	}
	base := &fakeClient{rows: make(map[[2]string]map[string]types.AttributeValue)}
	repo, err := NewRepositoryWithLayout(base, table, OutboxLayoutV2)
	if err != nil {
		t.Fatal(err)
	}
	oldReceipt, err := repo.Append(t.Context(), route, "actor", "once", e)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(base.tx.TransactItems[0], in.TransactItems[0]) || !reflect.DeepEqual(base.tx.TransactItems[2], in.TransactItems[2]) {
		t.Fatal("schedule plan changed existing immutable source or receipt")
	}
	receipt := in.TransactItems[2].Put.Item
	replayed, err := replay(receipt, route, getString(receipt, "pk"), getString(receipt, "intent"), e.Body())
	if err != nil || replayed != oldReceipt {
		t.Fatal("schedule plan broke durable idempotency replay")
	}
	repeat, err := planScheduledV2Append(p, table, c, route, "actor", "once", e)
	if err != nil || !reflect.DeepEqual(in, repeat) {
		t.Fatal("exact scheduled request not reproducible")
	}
	alt, err := planScheduledV2Append(p, table, next, route, "actor", "once", e)
	if err != nil || aws.ToString(alt.ClientRequestToken) == aws.ToString(in.ClientRequestToken) ||
		aws.ToString(base.tx.ClientRequestToken) == aws.ToString(in.ClientRequestToken) || len(aws.ToString(in.ClientRequestToken)) != 32 ||
		!reflect.DeepEqual(alt.TransactItems[2], in.TransactItems[2]) {
		t.Fatal("transport token not shape-specific or durable receipt changed with version")
	}
	job, marker := in.TransactItems[1].Put.Item, in.TransactItems[3].Put.Item
	outboxPK, _ := OutboxLayoutV2.address(route.Tenant(), e.ID())
	l, k, err := p.markerKey(c, e.ID(), e.AcceptedAt())
	if err != nil || getString(job, "pk") != outboxPK || getString(job, "sk") != outboxSK ||
		getString(job, "schema") != scheduledV2Schema || getString(job, "state") != "pending" ||
		job["body"] != nil || marker["body"] != nil || getString(marker, "pk") != duePK(l) || getString(marker, "sk") != k ||
		!reflect.DeepEqual(job[dueMarkerRevisionField], marker[dueMarkerRevisionField]) ||
		!reflect.DeepEqual(job["schedule_shard"], dueMarkerRevision(uint64(l.shard))) ||
		!reflect.DeepEqual(job["schedule_shards"], dueMarkerRevision(uint64(c.shards))) ||
		!reflect.DeepEqual(job["schedule_version"], dueMarkerRevision(uint64(c.version))) ||
		!reflect.DeepEqual(job["lease_due_ns"], number(e.AcceptedAt().UnixNano())) {
		t.Fatal("scheduled OUTBOX and DUE rows do not share exact placement or due revision")
	}
}

func TestScheduledAppendFencesExistingUnscheduledWorker(t *testing.T) {
	r := topicRoute(t, "tenant", "world", "shared")
	c := dueConfig{r.Tenant(), 1, 1}
	p, _ := newDuePlanner([32]byte{1}, []dueConfig{c})
	e := msg(t, "test-id", "synthetic", 100)
	in, err := planScheduledV2Append(p, "fixture-table", c, r, "actor", "once", e)
	if err != nil {
		t.Fatal(err)
	}
	pending := in.TransactItems[1].Put.Item
	fake := &leaseFake{override: func(_ context.Context, q *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
		if getString(q.Key, "pk") != getString(pending, "pk") || getString(q.Key, "sk") != outboxSK ||
			!strings.Contains(aws.ToString(q.ConditionExpression), "#schema = :schema") || q.ExpressionAttributeNames["#schema"] != "schema" ||
			getString(q.ExpressionAttributeValues, ":schema") != outboxV2Schema ||
			getString(q.ExpressionAttributeValues, ":schema") == getString(pending, "schema") {
			t.Fatal("legacy writer not fenced by exact schema predicate")
		}
		return nil, &types.ConditionalCheckFailedException{}
	}}
	worker, err := NewLeaseRepositoryWithLayout(fake, "fixture-table", func() time.Time { return e.AcceptedAt() }, OutboxLayoutV2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := worker.Claim(t.Context(), r.Tenant(), e.ID(), "worker", time.Second); err != ErrNotClaimable {
		t.Fatalf("scheduled schema leaked a legacy claim: %v", err)
	}
}

func TestScheduledAppendRejectsInvalidScopeAndTime(t *testing.T) {
	r := topicRoute(t, "tenant", "world", "shared")
	foreign := topicRoute(t, "other", "world", "shared")
	c := dueConfig{r.Tenant(), 1, 1}
	p, _ := newDuePlanner([32]byte{1}, []dueConfig{c, {foreign.Tenant(), 1, 1}})
	e := msg(t, "test-id", "synthetic", 100)
	outOfRange, err := message.NewEnvelope(e.ID(), e.Body(), time.Unix(0, dueMaxNanos).Add(time.Nanosecond))
	if err != nil {
		t.Fatal(err)
	}
	badBody := msg(t, "test-id", string([]byte{255}), 100)
	for _, test := range []struct {
		config             dueConfig
		table, actor, idem string
		envelope           message.Envelope
	}{
		{dueConfig{r.Tenant(), 2, 1}, "fixture-table", "actor", "once", e},
		{dueConfig{foreign.Tenant(), 1, 1}, "fixture-table", "actor", "once", e},
		{c, "x", "actor", "once", e}, {c, "fixture-table", "", "once", e},
		{c, "fixture-table", "actor", "bad/key", e},
		{c, "fixture-table", "actor", "once", badBody},
		{c, "fixture-table", "actor", "once", outOfRange},
		{c, "fixture-table", "actor", "once", message.Envelope{}},
	} {
		if tx, err := planScheduledV2Append(p, test.table, test.config, r, test.actor, test.idem, test.envelope); tx != nil || err != errDuePlan {
			t.Fatal("invalid scheduled accept returned request")
		}
	}
}
