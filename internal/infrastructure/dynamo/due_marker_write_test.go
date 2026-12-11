package dynamo

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func TestDueMarkerInsertUsesCanonicalReaderContract(t *testing.T) {
	c := dueConfig{testDueTenant(t, "tenant"), 17, 1}
	p, err := newDuePlanner([32]byte{1}, []dueConfig{c})
	if err != nil {
		t.Fatal(err)
	}
	id := testDueID(t, "synthetic-id")
	at := time.Unix(1700000000, 1)
	a, err := planDueMarkerTransition(p, "fixture-table", c, id, nil, &dueMarkerPosition{at, 1})
	if err != nil || len(a) != 1 || a[0].Put == nil {
		t.Fatalf("could not plan insert: %v", err)
	}
	put := a[0].Put
	if aws.ToString(put.TableName) != "fixture-table" ||
		aws.ToString(put.ConditionExpression) != "attribute_not_exists(#pk) AND attribute_not_exists(#sk)" ||
		put.ReturnValuesOnConditionCheckFailure != types.ReturnValuesOnConditionCheckFailureNone ||
		!reflect.DeepEqual(put.ExpressionAttributeNames, map[string]string{"#pk": "pk", "#sk": "sk"}) ||
		!reflect.DeepEqual(put.Item, markerFixture(t, p, c, id.String(), at)) {
		t.Fatal("insert does not match absent-row metadata-only contract")
	}
	r, err := newDueReader(dueMockQuery(func(_ context.Context, in *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
		if getString(in.ExpressionAttributeValues, ":pk") != getString(put.Item, "pk") {
			t.Fatal("marker not in planned query")
		}
		return &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{put.Item}}, nil
	}), p, "fixture-table")
	if err != nil {
		t.Fatal(err)
	}
	batch, _, err := r.readTurn(t.Context(), 0, 1, at, 1, nil)
	if err != nil || len(batch) != 1 || len(batch[0].hints) != 1 || batch[0].hints[0].id != id ||
		!batch[0].hints[0].when.Equal(at) || batch[0].hints[0].revision != 1 {
		t.Fatalf("existing decoder did not accept candidate marker: %v", err)
	}
}

func TestDueMarkerUpdateMoveDeletePreconditions(t *testing.T) {
	c := dueConfig{testDueTenant(t, "tenant"), 17, 4}
	p, _ := newDuePlanner([32]byte{1}, []dueConfig{c})
	id := testDueID(t, "id")
	before := dueMarkerPosition{time.Unix(1700000000, 100), 6}
	// A retry may legitimately be due before the prior lease-expiry marker.
	// 重试的到期时间可以早于原先的租约到期提示记录。
	after := dueMarkerPosition{before.when.Add(-time.Second), 7}
	move, err := planDueMarkerTransition(p, "fixture-table", c, id, &before, &after)
	if err != nil || len(move) != 2 || move[0].Delete == nil || move[1].Put == nil {
		t.Fatalf("unexpected move: %v", err)
	}
	del, put := move[0].Delete, move[1].Put
	wantOld, _ := dueMarkerKey(p, c, id, before.when)
	wantNew, _ := dueMarkerKey(p, c, id, after.when)
	if !reflect.DeepEqual(wantOld, del.Key) ||
		getString(put.Item, "pk") != getString(wantOld, "pk") ||
		getString(put.Item, "sk") != getString(wantNew, "sk") ||
		getString(del.Key, "sk") == getString(put.Item, "sk") ||
		getString(put.Item, "message_id") != id.String() ||
		!reflect.DeepEqual(put.Item[dueMarkerRevisionField], dueMarkerRevision(7)) ||
		aws.ToString(put.ConditionExpression) != "attribute_not_exists(#pk) AND attribute_not_exists(#sk)" ||
		del.ReturnValuesOnConditionCheckFailure != types.ReturnValuesOnConditionCheckFailureNone {
		t.Fatal("move changed logical scope or can overwrite an existing destination")
	}
	wantExpr := "#pk = :pk AND #sk = :sk AND #id = :id AND #rev = :before"
	wantNames := map[string]string{"#pk": "pk", "#sk": "sk", "#id": "message_id", "#rev": "schedule_revision"}
	wantValues := map[string]types.AttributeValue{":pk": wantOld["pk"], ":sk": wantOld["sk"], ":id": str(id.String()), ":before": dueMarkerRevision(6)}
	if aws.ToString(del.ConditionExpression) != wantExpr || !reflect.DeepEqual(del.ExpressionAttributeNames, wantNames) ||
		!reflect.DeepEqual(del.ExpressionAttributeValues, wantValues) {
		t.Fatal("move failed to fence the exact predecessor")
	}
	terminal, err := planDueMarkerTransition(p, "fixture-table", c, id, &before, nil)
	if err != nil || len(terminal) != 1 || !reflect.DeepEqual(terminal[0].Delete, del) {
		t.Fatal("terminal delete not fenced identically")
	}
	same, err := planDueMarkerTransition(p, "fixture-table", c, id, &before, &dueMarkerPosition{before.when.In(time.FixedZone("other", 3600)), 7})
	if err != nil || len(same) != 1 || same[0].Update == nil {
		t.Fatal("same physical key did not coalesce")
	}
	u := same[0].Update
	wantValues[":after"] = dueMarkerRevision(7)
	if !reflect.DeepEqual(u.Key, del.Key) || aws.ToString(u.ConditionExpression) != wantExpr ||
		aws.ToString(u.UpdateExpression) != "SET #rev = :after" || !reflect.DeepEqual(u.ExpressionAttributeNames, wantNames) ||
		!reflect.DeepEqual(u.ExpressionAttributeValues, wantValues) ||
		u.ReturnValuesOnConditionCheckFailure != types.ReturnValuesOnConditionCheckFailureNone {
		t.Fatal("same-key transition lacked revision compare and update")
	}
}

func TestDueMarkerRejectsInvalidRevisionTimeAndScope(t *testing.T) {
	c := dueConfig{testDueTenant(t, "TENANT"), 17, 4}
	p, _ := newDuePlanner([32]byte{1}, []dueConfig{c})
	id := testDueID(t, "id")
	at := time.Unix(1700000000, 100)
	pos := func(n uint64) *dueMarkerPosition { return &dueMarkerPosition{at, n} }
	for _, tc := range []struct {
		scope         dueConfig
		before, after *dueMarkerPosition
	}{
		{c, nil, nil}, {c, nil, pos(0)}, {c, nil, pos(2)}, {c, pos(0), nil}, {c, pos(2), pos(2)},
		{c, pos(2), pos(1)}, {c, pos(2), pos(4)}, {c, pos(^uint64(0)), pos(0)},
		{c, nil, &dueMarkerPosition{time.Unix(-1, 0), 1}},
		{c, pos(1), &dueMarkerPosition{time.Unix(0, dueMaxNanos).Add(time.Nanosecond), 2}},
		{dueConfig{testDueTenant(t, "tenant"), 17, 4}, nil, pos(1)},
		{dueConfig{c.tenant, 18, 4}, pos(1), pos(2)},
		{dueConfig{c.tenant, 17, 8}, pos(1), nil},
	} {
		if got, err := planDueMarkerTransition(p, "fixture-table", tc.scope, id, tc.before, tc.after); got != nil || err != errDuePlan {
			t.Fatal("invalid input produced transaction actions")
		}
	}
}
