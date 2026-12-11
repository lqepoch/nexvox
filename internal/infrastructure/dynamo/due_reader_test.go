package dynamo

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type dueMockQuery func(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)

func (f dueMockQuery) Query(c context.Context, i *dynamodb.QueryInput, o ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	return f(c, i, o...)
}

func markerFixture(t *testing.T, p *duePlanner, c dueConfig, id string, when time.Time) map[string]types.AttributeValue {
	t.Helper()
	l, k, err := p.markerKey(c, testDueID(t, id), when)
	if err != nil {
		t.Fatal(err)
	}
	return map[string]types.AttributeValue{"pk": str(duePK(l)), "sk": str(k), "message_id": str(id), "schedule_revision": &types.AttributeValueMemberN{Value: "1"}}
}

func TestDueReaderFairTurnAndAuthenticatedContinuation(t *testing.T) {
	a, b := dueConfig{testDueTenant(t, "A"), 1, 1}, dueConfig{testDueTenant(t, "B"), 1, 1}
	p, err := newDuePlanner([32]byte{1}, []dueConfig{a, b})
	if err != nil {
		t.Fatal(err)
	}
	when := time.Unix(1700000000, 99)
	rowA := markerFixture(t, p, a, "first", when)
	rowB := markerFixture(t, p, b, "first", when)
	rowNext := markerFixture(t, p, a, "second", when)
	calls := 0
	r, err := newDueReader(dueMockQuery(func(ctx context.Context, in *dynamodb.QueryInput, opts ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
		calls++
		var sdk dynamodb.Options
		for _, opt := range opts {
			opt(&sdk)
		}
		if _, ok := sdk.Retryer.(aws.NopRetryer); !ok || sdk.RetryMaxAttempts != 1 {
			t.Fatal("implicit SDK retry")
		}
		if d, ok := ctx.Deadline(); !ok || time.Until(d) > dueQueryBudget || aws.ToString(in.TableName) != "proof-table" ||
			!aws.ToBool(in.ConsistentRead) || !aws.ToBool(in.ScanIndexForward) || aws.ToInt32(in.Limit) != duePageLimit ||
			in.IndexName != nil || in.FilterExpression != nil ||
			aws.ToString(in.KeyConditionExpression) != "#pk = :pk AND #sk <= :upper" ||
			aws.ToString(in.ProjectionExpression) != "#pk, #sk, #id, #rev" ||
			in.ExpressionAttributeNames["#rev"] != "schedule_revision" || getString(in.ExpressionAttributeValues, ":upper") != fmt.Sprintf("%019d#~", when.UnixNano()) {
			t.Fatal("unbounded or wrong-scope Query")
		}
		row := rowA
		if calls == 2 {
			row = rowB
		}
		if calls == 3 {
			row = rowNext
			if len(in.ExclusiveStartKey) != 2 || getString(in.ExclusiveStartKey, "pk") != getString(rowA, "pk") ||
				getString(in.ExclusiveStartKey, "sk") != getString(rowA, "sk") {
				t.Fatal("not exact exclusive start")
			}
		} else if len(in.ExclusiveStartKey) != 0 {
			t.Fatal("unexpected provider cursor")
		}
		if getString(in.ExpressionAttributeValues, ":pk") != getString(row, "pk") {
			t.Fatal("missed fair tenant scope")
		}
		got := &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{row}}
		if calls == 1 {
			got.LastEvaluatedKey = map[string]types.AttributeValue{"pk": row["pk"], "sk": row["sk"]}
		}
		return got, nil
	}), p, "proof-table")
	if err != nil {
		t.Fatal(err)
	}
	batch, next, err := r.readTurn(t.Context(), 0, 2, when, 1, nil)
	if err != nil || next != 0 || len(batch) != 2 || batch[0].continuation == nil || batch[1].continuation != nil ||
		len(batch[0].hints) != 1 || !batch[0].hints[0].when.Equal(when) || batch[0].hints[0].revision != 1 {
		t.Fatalf("incorrect due turn: %v", err)
	}
	c := *batch[0].continuation
	tokens := map[dueLane]dueCheckpoint{batch[0].lane: c}
	if got, cursor, err := r.readTurn(t.Context(), 1, 1, when, 1, tokens); got != nil || cursor != 1 || err != errDuePlan || calls != 2 {
		t.Fatal("cursor moved a checkpoint to another lane")
	}
	c.mac[0] ^= 1
	if got, _, err := r.readTurn(t.Context(), 0, 1, when, 1, map[dueLane]dueCheckpoint{batch[0].lane: c}); got != nil || err != errDuePlan || calls != 2 {
		t.Fatal("forged checkpoint reached storage")
	}
	if got, _, err := r.readTurn(t.Context(), 0, 1, when, 2, tokens); got != nil || err != errDuePlan || calls != 2 {
		t.Fatal("stale sweep checkpoint reached storage")
	}
	second, next, err := r.readTurn(t.Context(), 0, 1, when, 1, tokens)
	if err != nil || next != 1 || len(second) != 1 || second[0].hints[0].id.String() != "second" || second[0].continuation != nil || calls != 3 {
		t.Fatalf("did not finish exact resumed lane: %v", err)
	}
}

func TestDueReaderRejectsIncompleteOrCorruptProviderPages(t *testing.T) {
	c := dueConfig{testDueTenant(t, "tenant"), 1, 1}
	p, _ := newDuePlanner([32]byte{1}, []dueConfig{c})
	when := time.Unix(1700000000, 99)
	for _, name := range []string{"cross-tenant", "future", "duplicate", "reverse", "bad-id", "bad-revision", "over-limit", "extra-field", "empty-continuation", "unwitnessed-key", "bad-key-shape", "error", "nil", "cancel"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			r, _ := newDueReader(dueMockQuery(func(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
				a := markerFixture(t, p, c, "a", when.Add(-time.Nanosecond))
				b := markerFixture(t, p, c, "b", when)
				out := &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{a, b}}
				switch name {
				case "cross-tenant":
					a["pk"] = str("TENANT#other#DUE#1#00")
				case "future":
					out.Items[1] = markerFixture(t, p, c, "b", when.Add(time.Nanosecond))
				case "duplicate":
					out.Items[1] = markerFixture(t, p, c, "a", when)
				case "reverse":
					out.Items[0], out.Items[1] = b, a
				case "bad-id":
					a["message_id"] = str("different")
				case "bad-revision":
					b["schedule_revision"] = &types.AttributeValueMemberN{Value: "01"}
				case "over-limit":
					out.Items = make([]map[string]types.AttributeValue, 65)
				case "extra-field":
					a["body"] = str("unexpected data")
				case "empty-continuation":
					out.Items = nil
					out.LastEvaluatedKey = map[string]types.AttributeValue{"pk": a["pk"], "sk": a["sk"]}
				case "unwitnessed-key":
					out.LastEvaluatedKey = map[string]types.AttributeValue{"pk": a["pk"], "sk": a["sk"]}
				case "bad-key-shape":
					out.LastEvaluatedKey = map[string]types.AttributeValue{"pk": b["pk"], "sk": b["sk"], "third": str("wrong")}
				case "error":
					return nil, errors.New("provider detail")
				case "nil":
					return nil, nil
				case "cancel":
					cancel()
				}
				return out, nil
			}), p, "proof-table")
			if got, next, err := r.readTurn(ctx, 0, 1, when, 1, nil); got != nil || next != 0 || err != errDueUnavailable {
				t.Fatalf("corrupt page advanced or leaked: err=%v", err)
			}
		})
	}
}

func TestDueReaderTurnCapAndCancellation(t *testing.T) {
	c := dueConfig{testDueTenant(t, "tenant"), 1, 16}
	p, _ := newDuePlanner([32]byte{1}, []dueConfig{c})
	calls := 0
	r, _ := newDueReader(dueMockQuery(func(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
		calls++
		return &dynamodb.QueryOutput{}, nil
	}), p, "proof-table")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	at := time.Unix(1700000000, 99)
	if _, _, err := r.readTurn(ctx, 0, 4, at, 1, nil); err != errDueUnavailable || calls != 0 {
		t.Fatal("canceled turn reached Query")
	}
	if _, _, err := r.readTurn(t.Context(), 0, 5, at, 1, nil); err != errDuePlan || calls != 0 {
		t.Fatal("budget allowed fifth request")
	}
	if pages, next, err := r.readTurn(t.Context(), 0, 4, at, 1, nil); len(pages) != 4 || next != 4 || err != nil || calls != 4 {
		t.Fatal("expected capped empty pages")
	}
}
