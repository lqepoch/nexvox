package dynamo

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

type historyBatchTest func(context.Context, *dynamodb.BatchGetItemInput, ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error)

func (f historyBatchTest) BatchGetItem(c context.Context, i *dynamodb.BatchGetItemInput, o ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	return f(c, i, o...)
}

func hydrationRow(route channel.WorldChannelKey, c HistoryCandidate, body string) map[string]types.AttributeValue {
	row := item(messagePartitionKey(route.Tenant(), c.ID), messageSK, route.Tenant().String(), route.World().String(), route.Channel().String(), c.ID.String(), c.AcceptedAt.UTC().Format(time.RFC3339Nano))
	row["body"] = str(body)
	return row
}

func TestHistoryHydrationUnorderedAndRetryExactKeys(t *testing.T) {
	route := planRoute(t, "tenant", "world", "shared")
	at := utcDate()
	ids := []HistoryCandidate{{planID(t, "z"), at}, {planID(t, "y"), at}, {planID(t, "x"), at.Add(-time.Nanosecond)}}
	calls := 0
	const table = "history-table"
	h, err := NewHistoryHydrator(historyBatchTest(func(ctx context.Context, in *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
		calls++
		var cfg dynamodb.Options
		for _, set := range opts {
			set(&cfg)
		}
		ask := in.RequestItems[table]
		if _, ok := cfg.Retryer.(aws.NopRetryer); !ok || cfg.RetryMaxAttempts != 1 {
			t.Fatal("implicit retry")
		}
		if _, ok := ctx.Deadline(); !ok || !aws.ToBool(ask.ConsistentRead) || len(in.RequestItems) != 1 ||
			aws.ToString(ask.ProjectionExpression) != "#pk, #sk, #schema, #tenant, #world, #channel, #id, #at, #body" {
			t.Fatal("not an exact strong projected batch")
		}
		want := ids
		if calls == 2 {
			want = ids[1:2]
		}
		if len(ask.Keys) != len(want) {
			t.Fatal("request expanded or retried successful key")
		}
		for i, key := range ask.Keys {
			if len(key) != 2 || getString(key, "pk") != messagePartitionKey(route.Tenant(), want[i].ID) || getString(key, "sk") != messageSK {
				t.Fatal("requested incorrect key")
			}
		}
		if calls == 1 {
			return &dynamodb.BatchGetItemOutput{
				Responses:       map[string][]map[string]types.AttributeValue{table: {hydrationRow(route, ids[2], "third"), hydrationRow(route, ids[0], "first")}},
				UnprocessedKeys: map[string]types.KeysAndAttributes{table: {Keys: ask.Keys[1:2]}},
			}, nil
		}
		return &dynamodb.BatchGetItemOutput{Responses: map[string][]map[string]types.AttributeValue{table: {hydrationRow(route, ids[1], "second")}}}, nil
	}), table)
	if err != nil {
		t.Fatal(err)
	}
	got, err := h.Hydrate(t.Context(), route, ids)
	if err != nil || calls != 2 || len(got) != 3 || got[0].Body() != "first" || got[1].Body() != "second" || got[2].Body() != "third" {
		t.Fatalf("did not restore validated candidate order: calls=%d err=%v", calls, err)
	}
}

func TestHistoryHydrationDoesNotReturnPartialOrUnverifiedBodies(t *testing.T) {
	route := planRoute(t, "tenant", "world", "shared")
	at := utcDate()
	ids := []HistoryCandidate{{planID(t, "z"), at}, {planID(t, "y"), at}}
	const table = "history-table"
	for _, name := range []string{"foreign-tenant", "foreign-room", "wrong-time", "invalid-body", "oversize", "duplicate", "missing", "foreign-table", "forged-retry", "remaining-after-retry", "cancelled", "provider-error"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			h, _ := NewHistoryHydrator(historyBatchTest(func(_ context.Context, in *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
				calls++
				a, b := hydrationRow(route, ids[0], "private"), hydrationRow(route, ids[1], "private")
				out := &dynamodb.BatchGetItemOutput{Responses: map[string][]map[string]types.AttributeValue{table: {a, b}}}
				switch name {
				case "foreign-tenant":
					b["tenant"] = str("other")
				case "foreign-room":
					b["channel"] = str("elsewhere")
				case "wrong-time":
					b["accepted_at"] = str(at.Add(-time.Nanosecond).Format(time.RFC3339Nano))
				case "invalid-body":
					b["body"] = str(string([]byte{255}))
				case "oversize":
					b["body"] = str(strings.Repeat("x", maxBodyBytes+1))
				case "duplicate":
					out.Responses[table][1] = a
				case "missing":
					out.Responses[table] = out.Responses[table][:1]
				case "foreign-table":
					out.Responses = map[string][]map[string]types.AttributeValue{"other": {a, b}}
				case "forged-retry":
					out.Responses[table] = out.Responses[table][:1]
					out.UnprocessedKeys = map[string]types.KeysAndAttributes{table: {Keys: in.RequestItems[table].Keys[:1]}}
				case "remaining-after-retry":
					out.Responses = nil
					out.UnprocessedKeys = in.RequestItems
				case "cancelled":
					cancel()
				case "provider-error":
					return nil, errors.New("private provider detail")
				}
				return out, nil
			}), table)
			got, err := h.Hydrate(ctx, route, ids)
			want := 1
			if name == "remaining-after-retry" {
				want = 2
			}
			if got != nil || err != ErrHistoryUnavailable || calls != want {
				t.Fatalf("did not fail closed: calls=%d err=%v", calls, err)
			}
		})
	}
}

func TestHistoryHydrationInputBoundsBeforeIO(t *testing.T) {
	route := planRoute(t, "tenant", "world", "shared")
	h, _ := NewHistoryHydrator(historyBatchTest(func(context.Context, *dynamodb.BatchGetItemInput, ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
		t.Fatal("invalid candidates must not reach IO")
		return nil, nil
	}), "history-table")
	valid := HistoryCandidate{planID(t, "z"), utcDate()}
	for _, c := range [][]HistoryCandidate{{{}}, {valid, valid}, {valid, {planID(t, "other"), utcDate().Add(time.Second)}}, make([]HistoryCandidate, 52)} {
		if result, err := h.Hydrate(t.Context(), route, c); result != nil || err != ErrHistoryPlan {
			t.Fatal("invalid candidate list accepted")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if result, err := h.Hydrate(ctx, route, []HistoryCandidate{valid}); result != nil || err != ErrHistoryUnavailable {
		t.Fatal("cancelled scope accepted")
	}
}
