package dynamo

import (
	"errors"
	"maps"
	"reflect"
	"testing"
	"time"
)

func TestOutboxLayoutPreservesReceiptAndLegacyWireIdentity(t *testing.T) {
	ctx := t.Context()
	route := topicRoute(t, "tenant-a", "world", "room")
	accepted := msg(t, "m-stable", "same | <世界>", 0)
	const legacyIntent = "2acdb7ab1e97ef6147ca1bf4cf6ae79eef627abebfe34de7a4cbc228872571f3"
	const legacyToken = "d80f84a75556acdadff64ea63048b211"
	const receiptPK = "TENANT#tenant-a#SEND#e1944f3d17dbcd5065dd02ce56a33b23318c3ca586d307d5c62cef1098eb94dd"

	legacy, f := fixture(t)
	isolated, err := NewRepositoryWithLayout(f, "NexVox_Test", OutboxLayoutV2)
	expect(t, err, nil)
	first, err := legacy.Append(ctx, route, "actor", "idem", accepted)
	expect(t, err, nil)
	v1 := f.tx
	if *v1.ClientRequestToken != legacyToken ||
		getString(v1.TransactItems[2].Put.Item, "intent") != legacyIntent ||
		getString(v1.TransactItems[2].Put.Item, "pk") != receiptPK ||
		keyOf(v1.TransactItems[1].Put.Item) != ([2]string{"TENANT#tenant-a#MESSAGE#m-stable", "OUTBOX"}) {
		t.Fatal("default v1 request token, durable digest, receipt, or key moved")
	}

	replayed, err := isolated.Append(ctx, route, "actor", "idem", accepted)
	expect(t, err, nil)
	v2 := f.tx
	if replayed != first || len(f.rows) != 3 || f.reads != 1 ||
		keyOf(f.get.Key) != ([2]string{receiptPK, receiptSK}) || !*f.get.ConsistentRead {
		t.Fatal("v2 cross-layout replay failed to return the original receipt without another job")
	}
	if *v2.ClientRequestToken == *v1.ClientRequestToken ||
		!reflect.DeepEqual(v2.TransactItems[0], v1.TransactItems[0]) ||
		!reflect.DeepEqual(v2.TransactItems[2], v1.TransactItems[2]) {
		t.Fatal("layout changed immutable message/receipt parameters or reused the v1 transport token")
	}
	outbox := v2.TransactItems[1].Put.Item
	if keyOf(outbox) != ([2]string{"TENANT#tenant-a#OUTBOX#m-stable", "OUTBOX"}) ||
		getString(outbox, "schema") != outboxV2Schema || outbox["body"] != nil ||
		!validV2OutboxMetadata(outbox) || f.rows[keyOf(outbox)] != nil {
		t.Fatal("v2 outbox partition is wrong, leaked content, or was duplicated on replay")
	}

	_, err = isolated.Append(ctx, route, "actor", "idem", accepted)
	expect(t, err, nil)
	if *f.tx.ClientRequestToken != *v2.ClientRequestToken {
		t.Fatal("same exact v2 transaction lost its transport token")
	}
	_, err = isolated.Append(ctx, route, "actor", "new-logical-key", accepted)
	expect(t, err, ErrConflict)
	_, err = isolated.Append(ctx, route, "actor", "idem", msg(t, "different-id", "different intent", 0))
	expect(t, err, ErrConflict)
	if len(f.rows) != 3 {
		t.Fatal("a cross-layout conflict partially wrote records")
	}
}

func TestReverseLayoutReplayDoesNotRecreateLegacyJob(t *testing.T) {
	ctx := t.Context()
	r := topicRoute(t, "tenant-a", "world", "room")
	original := msg(t, "v2-first", "content", 0)
	newID := msg(t, "unused-id", original.Body(), 1)
	legacy, f := fixture(t)
	iso, err := NewRepositoryWithLayout(f, "NexVox_Test", OutboxLayoutV2)
	expect(t, err, nil)
	first, err := iso.Append(ctx, r, "actor", "idem", original)
	expect(t, err, nil)
	got, err := legacy.Append(ctx, r, "actor", "idem", newID)
	expect(t, err, nil)
	if got != first || len(f.rows) != 3 ||
		f.rows[[2]string{messagePartitionKey(r.Tenant(), original.ID()), outboxSK}] != nil ||
		f.rows[[2]string{messagePartitionKey(r.Tenant(), newID.ID()), outboxSK}] != nil ||
		f.rows[[2]string{"TENANT#tenant-a#OUTBOX#v2-first", outboxSK}] == nil {
		t.Fatal("legacy replay recreated a job or returned the generated replacement ID")
	}
}

func TestLeaseLayoutNeverFallsBackAndRejectsForeignSchema(t *testing.T) {
	ctx := t.Context()
	r := topicRoute(t, "tenant-a", "world", "room")
	e1, e2 := msg(t, "legacy", "legacy payload", 0), msg(t, "isolated", "v2 payload", 0)
	legacy, tx := fixture(t)
	v2, err := NewRepositoryWithLayout(tx, "NexVox_Test", OutboxLayoutV2)
	expect(t, err, nil)
	_, err = legacy.Append(ctx, r, "actor", "idem1", e1)
	expect(t, err, nil)
	_, err = v2.Append(ctx, r, "actor", "idem2", e2)
	expect(t, err, nil)
	f := &leaseFake{rows: make(map[[2]string]inputRecord)}
	for key, row := range tx.rows {
		f.rows[key] = inputRecord{item: maps.Clone(row)}
	}
	now := func() time.Time { return e1.AcceptedAt() }
	v1Worker, err := NewLeaseRepository(f, "NexVox_Test", now)
	expect(t, err, nil)
	v2Worker, err := NewLeaseRepositoryWithLayout(f, "NexVox_Test", now, OutboxLayoutV2)
	expect(t, err, nil)
	_, err = v1Worker.Claim(ctx, r.Tenant(), e2.ID(), "worker", time.Second)
	expect(t, err, ErrNotClaimable)
	_, err = v2Worker.Claim(ctx, r.Tenant(), e1.ID(), "worker", time.Second)
	expect(t, err, ErrNotClaimable)
	if f.calls != 2 {
		t.Fatal("wrong layout attempted a fallback or extra request")
	}

	expectedKey := [2]string{"TENANT#tenant-a#OUTBOX#isolated", "OUTBOX"}
	row := f.rows[expectedKey].item
	row["schema"] = str(schemaVersion)
	_, err = v2Worker.Claim(ctx, r.Tenant(), e2.ID(), "worker", time.Second)
	expect(t, err, ErrNotClaimable)
	if getString(row, "state") != "pending" || f.calls != 3 {
		t.Fatal("schema mismatch was not rejected by the write condition")
	}
	row["schema"] = str(outboxV2Schema)
	lease := mustLease(t, v2Worker, r, e2.ID(), "worker")
	in := f.rows[expectedKey].last
	if keyOf(in.Key) != expectedKey || getString(in.ExpressionAttributeValues, ":schema") != outboxV2Schema {
		t.Fatal("forwarded the wrong point key or schema")
	}
	calls := f.calls
	expect(t, v1Worker.Acknowledge(ctx, lease), ErrLeaseLost)
	if f.calls != calls {
		t.Fatal("a worker from a different layout attempted settlement")
	}
	expect(t, v2Worker.Acknowledge(ctx, lease), nil)
	if getString(f.rows[expectedKey].item, "state") != "published" ||
		getString(f.rows[[2]string{messagePartitionKey(r.Tenant(), e2.ID()), messageSK}].item, "body") != e2.Body() ||
		getString(f.rows[[2]string{messagePartitionKey(r.Tenant(), e1.ID()), outboxSK}].item, "state") != "pending" {
		t.Fatal("isolated settlement modified an unrelated row")
	}
}

func TestV2LeaseDoesNotReturnUnexpectedOutboxData(t *testing.T) {
	ctx := t.Context()
	r := topicRoute(t, "tenant-a", "world", "room")
	e := msg(t, "m1", "body", 0)
	_, tx := fixture(t)
	if _, err := NewRepositoryWithLayout(tx, "NexVox_Test", OutboxLayout(99)); !errors.Is(err, ErrInvalid) {
		t.Fatal("invalid writer layout accepted")
	}
	if _, err := NewLeaseRepositoryWithLayout(&leaseFake{}, "NexVox_Test", time.Now, OutboxLayout(99)); !errors.Is(err, ErrInvalid) {
		t.Fatal("invalid worker layout accepted")
	}
	if _, err := NewRepositoryWithLayout(nil, "NexVox_Test", OutboxLayoutV1); !errors.Is(err, ErrInvalid) {
		t.Fatal("unconfigured writer accepted")
	}
	writer, err := NewRepositoryWithLayout(tx, "NexVox_Test", OutboxLayoutV2)
	expect(t, err, nil)
	_, err = writer.Append(ctx, r, "actor", "idem", e)
	expect(t, err, nil)
	pk, _ := OutboxLayoutV2.address(r.Tenant(), e.ID())
	row := maps.Clone(tx.rows[[2]string{pk, outboxSK}])
	row["body"] = str("private accidental data")
	driver := &leaseFake{rows: map[[2]string]inputRecord{{pk, outboxSK}: {item: row}}}
	repo, err := NewLeaseRepositoryWithLayout(driver, "NexVox_Test", e.AcceptedAt, OutboxLayoutV2)
	expect(t, err, nil)
	lease, err := repo.Claim(ctx, r.Tenant(), e.ID(), "worker", time.Second)
	if !errors.Is(err, ErrCorrupt) || lease != (Lease{}) {
		t.Fatal("unexpected v2 outbox payload did not fail closed")
	}
}
