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

func TestHistoryHydrationRetryRebuildsExactTrustedScope(t *testing.T) {
	t.Run("adapter-budget-without-parent-deadline", func(t *testing.T) {
		verifyHistoryHydrationRetryScope(t, false)
	})
	t.Run("shorter-parent-deadline", func(t *testing.T) {
		verifyHistoryHydrationRetryScope(t, true)
	})
}

func verifyHistoryHydrationRetryScope(t *testing.T, shorterParent bool) {
	t.Helper()
	const table = "trusted-history-table"
	route := planRoute(t, "tenant", "world", "shared")
	at := utcDate()
	candidates := []HistoryCandidate{{planID(t, "id-z"), at}, {planID(t, "id-y"), at.Add(-time.Nanosecond)}}
	wantProjection := "#pk, #sk, #schema, #tenant, #world, #channel, #id, #at, #body"
	wantNames := map[string]string{
		"#pk": "pk", "#sk": "sk", "#schema": "schema", "#tenant": "tenant", "#world": "world",
		"#channel": "channel", "#id": "message_id", "#at": "accepted_at", "#body": "body",
	}
	wantKeys := []map[string]types.AttributeValue{
		{"pk": &types.AttributeValueMemberS{Value: "TENANT#tenant#MESSAGE#id-z"}, "sk": &types.AttributeValueMemberS{Value: "MESSAGE"}},
		{"pk": &types.AttributeValueMemberS{Value: "TENANT#tenant#MESSAGE#id-y"}, "sk": &types.AttributeValueMemberS{Value: "MESSAGE"}},
	}
	ctx := context.Background()
	var parentDeadline time.Time
	if shorterParent {
		parentDeadline = time.Now().Add(time.Second)
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, parentDeadline)
		defer cancel()
	}
	var started time.Time
	calls := 0
	var firstDeadline time.Time
	client := historyBatchTest(func(ctx context.Context, q *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
		calls++
		batch, exists := q.RequestItems[table]
		var cfg dynamodb.Options
		for _, opt := range opts {
			opt(&cfg)
		}
		deadline, bounded := ctx.Deadline()
		if _, ok := cfg.Retryer.(aws.NopRetryer); !ok || cfg.RetryMaxAttempts != 1 || !bounded ||
			!exists || len(q.RequestItems) != 1 || !aws.ToBool(batch.ConsistentRead) ||
			aws.ToString(batch.ProjectionExpression) != wantProjection || !reflect.DeepEqual(batch.ExpressionAttributeNames, wantNames) ||
			len(batch.AttributesToGet) != 0 {
			t.Fatal("provider response expanded the trusted table, projection, deadline or retries")
		}
		if calls == 1 {
			if shorterParent {
				if !deadline.Equal(parentDeadline) || deadline.After(started.Add(requestBudget)) {
					t.Fatal("did not inherit shorter parent deadline")
				}
			} else {
				// The bounded adapter context must have started between these observed times.
				// 有界适配器上下文必须在观测到的这两个时刻之间启动。
				if deadline.Before(started.Add(requestBudget)) || deadline.After(time.Now().Add(requestBudget)) {
					t.Fatal("background context did not receive the configured adapter deadline")
				}
			}
			firstDeadline = deadline
			if !reflect.DeepEqual(batch.Keys, wantKeys) {
				t.Fatal("initial request did not use exactly the two canonical message pk/sk maps")
			}
			// An exact unprocessed key is data; its accompanying flags do not
			// authorize a modified second request.
			// 未处理键是数据；附带的选项不授权改变第二次请求。
			return &dynamodb.BatchGetItemOutput{
				Responses: map[string][]map[string]types.AttributeValue{table: {hydrationRow(route, candidates[0], "first")}},
				UnprocessedKeys: map[string]types.KeysAndAttributes{table: {
					Keys:                     batch.Keys[1:],
					AttributesToGet:          []string{"actor_secret"},
					ConsistentRead:           aws.Bool(false),
					ProjectionExpression:     aws.String("#body, #secret"),
					ExpressionAttributeNames: map[string]string{"#body": "body", "#secret": "actor_secret"},
				}},
			}, nil
		}
		if calls != 2 || !deadline.Equal(firstDeadline) || !reflect.DeepEqual(batch.Keys, wantKeys[1:]) {
			t.Fatal("retry renewed the deadline or requested anything beyond the unprocessed message key")
		}
		return &dynamodb.BatchGetItemOutput{
			Responses: map[string][]map[string]types.AttributeValue{table: {hydrationRow(route, candidates[1], "second")}},
		}, nil
	})
	h, err := NewHistoryHydrator(client, table)
	if err != nil {
		t.Fatal(err)
	}
	started = time.Now()
	bodies, err := h.Hydrate(ctx, route, candidates)
	if err != nil || calls != 2 || len(bodies) != 2 || bodies[0].Body() != "first" || bodies[1].Body() != "second" {
		t.Fatalf("invalid bounded hydration result: calls=%d error=%v", calls, err)
	}
}

func TestHistoryReadersRejectResourceIdentifiersInsteadOfLiteralTable(t *testing.T) {
	// This is a literal-table check, not verification of the injected client's Region.
	// 这是字面表名校验，不验证注入客户端的区域。
	client := historyBatchTest(func(context.Context, *dynamodb.BatchGetItemInput, ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
		t.Fatal("constructor unexpectedly queried a provider")
		return nil, nil
	})
	query := historyQueryTest(func(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
		t.Fatal("constructor unexpectedly queried a provider")
		return nil, nil
	})
	for _, table := range []string{
		"arn:aws:dynamodb:ca-central-1:123456789012:table/foreign",
		"https://fixture.invalid/table", "fixture/index/name", "fixture#alternate", " fixture ",
	} {
		if reader, err := NewHistoryReader(query, table); reader != nil || err != ErrHistoryPlan {
			t.Fatal("pointer reader accepted a misplaced resource identifier")
		}
		if hydrator, err := NewHistoryHydrator(client, table); hydrator != nil || err != ErrHistoryPlan {
			t.Fatal("hydrator accepted a misplaced resource identifier")
		}
	}
}
