package dynamo

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type historyQueryTest func(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)

func (f historyQueryTest) Query(c context.Context, i *dynamodb.QueryInput, o ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	return f(c, i, o...)
}

func testPointer(t *testing.T, l HistoryLayout, at time.Time, id string) map[string]types.AttributeValue {
	t.Helper()
	key, err := l.Key(at, planID(t, id))
	if err != nil {
		t.Fatal(err)
	}
	return map[string]types.AttributeValue{
		"pk": str(key.PartitionKey), "sk": str(key.SortKey), "schema": str(historyPointerSchema),
		"tenant": str(l.Route.Tenant().String()), "world": str(l.Route.World().String()), "channel": str(l.Route.Channel().String()),
		"message_id": str(id), "accepted_at": str(at.UTC().Format(historyUTCTime)),
		"layout_epoch": &types.AttributeValueMemberN{Value: strconv.FormatUint(uint64(l.Epoch), 10)},
	}
}

func TestHistoryReaderExactRequestsAndOrderedLookahead(t *testing.T) {
	l := HistoryLayout{Route: planRoute(t, "our-tenant", "the-world", "shared-route"), Epoch: 42, Shards: 4}
	at := utcDate()
	window := HistoryWindow{From: at.Add(-15 * time.Second), Through: at}
	anchor := HistoryAnchor{at, planID(t, "msgZ")}
	byKey := map[string][]map[string]types.AttributeValue{}
	for _, item := range []struct {
		id string
		at time.Time
	}{{"msgZ", at}, {"msgY", at}, {"msgA", at}, {"msgOld", at.Add(-10 * time.Second)}} {
		row := testPointer(t, l, item.at, item.id)
		pk := getString(row, "pk")
		byKey[pk] = append(byKey[pk], row)
	}
	plans, err := l.Plan(window, anchor, 2)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	client := historyQueryTest(func(ctx context.Context, in *dynamodb.QueryInput, opts ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
		p := plans[calls/4].Partitions[calls%4]
		calls++
		var config dynamodb.Options
		for _, apply := range opts {
			apply(&config)
		}
		if _, ok := config.Retryer.(aws.NopRetryer); !ok || config.RetryMaxAttempts != 1 {
			t.Fatal("SDK retries not disabled")
		}
		if _, ok := ctx.Deadline(); !ok || aws.ToString(in.TableName) != "literal-table" || in.IndexName != nil ||
			in.FilterExpression != nil || len(in.ExclusiveStartKey) != 0 || !aws.ToBool(in.ConsistentRead) || in.ScanIndexForward == nil || *in.ScanIndexForward ||
			aws.ToInt32(in.Limit) != int32(p.Limit) || getString(in.ExpressionAttributeValues, ":pk") != p.PartitionKey ||
			getString(in.ExpressionAttributeValues, ":lower") != p.LowerSortKey || getString(in.ExpressionAttributeValues, ":upper") != p.UpperSortKey ||
			aws.ToString(in.KeyConditionExpression) != "#pk = :pk AND #sk BETWEEN :lower AND :upper" ||
			aws.ToString(in.ProjectionExpression) != "#pk, #sk, #schema, #tenant, #world, #channel, #epoch, #id, #at" {
			t.Fatal("unexpected request shape or scope")
		}
		return &dynamodb.QueryOutput{Items: byKey[p.PartitionKey]}, nil
	})
	r, err := NewHistoryReader(client, "literal-table")
	if err != nil {
		t.Fatal(err)
	}
	got, err := r.Candidates(t.Context(), l, window, anchor, 2)
	if err != nil || calls != 8 || len(got) != 3 || got[0].ID.String() != "msgY" || got[1].ID.String() != "msgA" || got[2].ID.String() != "msgOld" {
		t.Fatalf("unexpected lookahead or order: %v %d %v", got, calls, err)
	}
}

func TestHistoryReaderFailsClosed(t *testing.T) {
	l := HistoryLayout{Route: planRoute(t, "our-tenant", "the-world", "shared-route"), Epoch: 1, Shards: 1}
	at := utcDate()
	w := HistoryWindow{at.Add(-time.Hour), at}
	for _, name := range []string{"provider-error", "nil-output", "short-page", "foreign-row", "extra-body", "same-id-different-time", "bad-order", "over-limit", "context-cancelled", "fake-cursor", "outside-window"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			fake := historyQueryTest(func(_ context.Context, in *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
				calls++
				row := testPointer(t, l, at, "id-z")
				result := &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{row}}
				switch name {
				case "provider-error":
					return nil, errors.New("provider error with secret")
				case "nil-output":
					return nil, nil
				case "short-page":
					result.LastEvaluatedKey = map[string]types.AttributeValue{"pk": row["pk"], "sk": row["sk"]}
				case "foreign-row":
					row["tenant"] = str("foreign")
				case "extra-body":
					row["body"] = str("unexpected")
				case "same-id-different-time":
					result.Items = append(result.Items, testPointer(t, l, at.Add(-time.Nanosecond), "id-z"))
				case "bad-order":
					result.Items = append(result.Items, testPointer(t, l, at, "id-zZ"))
				case "over-limit":
					for range int(*in.Limit) {
						result.Items = append(result.Items, row)
					}
				case "context-cancelled":
					cancel()
				case "fake-cursor":
					b := testPointer(t, l, at, "id-y")
					result.Items = append(result.Items, b)
					result.LastEvaluatedKey = map[string]types.AttributeValue{"pk": row["pk"], "sk": row["sk"]}
				case "outside-window":
					result.Items[0] = testPointer(t, l, at.Add(time.Nanosecond), "id-z")
				}
				return result, nil
			})
			r, _ := NewHistoryReader(fake, "test-table")
			got, err := r.Candidates(ctx, l, w, HistoryAnchor{}, 1)
			if got != nil || err != ErrHistoryUnavailable || calls != 1 {
				t.Fatalf("failed open: %v %v %d", got, err, calls)
			}
		})
	}
}

func TestHistoryReaderBudgetAndCancellationBeforeIO(t *testing.T) {
	l := HistoryLayout{Route: planRoute(t, "tenant", "world", "shared"), Epoch: 1, Shards: 8}
	at := utcDate()
	w := HistoryWindow{at.Add(-historyMaxWindow), at}
	calls := 0
	fake := historyQueryTest(func(_ context.Context, in *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
		calls++
		if *in.Limit != 51 || calls > 64 {
			t.Fatal("budget exceeded")
		}
		return &dynamodb.QueryOutput{}, nil
	})
	r, _ := NewHistoryReader(fake, "test-table")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := r.Candidates(ctx, l, w, HistoryAnchor{}, 50); got != nil || err != ErrHistoryUnavailable || calls != 0 {
		t.Fatal("cancellation should stop before first request")
	}
	if got, err := r.Candidates(t.Context(), l, w, HistoryAnchor{}, 51); got != nil || err != ErrHistoryPlan || calls != 0 {
		t.Fatal("invalid plan should stop before first request")
	}
	if got, err := r.Candidates(t.Context(), l, w, HistoryAnchor{}, 50); len(got) != 0 || err != nil || calls != 64 {
		t.Fatalf("incorrect completion or budget: %d %v", calls, err)
	}
}
