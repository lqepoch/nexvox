package dynamo_test

import (
	"context"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/infrastructure/dynamo"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

func TestDynamoDBLocalOutboxLayouts(t *testing.T) {
	if os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("opt-in: run tests/integration/dynamo/verify.sh with the pinned AWS archive")
	}
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	assertError(t, err, nil)
	t.Cleanup(closeTransport)
	for _, tc := range []struct {
		name           string
		initial, other dynamo.OutboxLayout
	}{
		{"v1-to-v2", dynamo.OutboxLayoutV1, dynamo.OutboxLayoutV2},
		{"v2-to-v1", dynamo.OutboxLayoutV2, dynamo.OutboxLayoutV1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			table := localfixture.Table(t, ctx, client)
			read := func(pk, sk string) map[string]types.AttributeValue {
				t.Helper()
				out, err := client.GetItem(ctx, &dynamodb.GetItemInput{
					TableName: &table, ConsistentRead: aws.Bool(true),
					Key: map[string]types.AttributeValue{
						"pk": &types.AttributeValueMemberS{Value: pk},
						"sk": &types.AttributeValueMemberS{Value: sk},
					},
				})
				assertError(t, err, nil)
				return out.Item
			}
			initial, err := dynamo.NewRepositoryWithLayout(client, table, tc.initial)
			assertError(t, err, nil)
			other, err := dynamo.NewRepositoryWithLayout(client, table, tc.other)
			assertError(t, err, nil)
			at := time.Date(2026, 12, 11, 6, 0, 0, 123, time.UTC)
			route := accountRoute(t, "layout-proof")
			first := envelope(t, "m-layout", "synthetic secret body", at)
			reissued := envelope(t, "m-unused", first.Body(), at.Add(time.Second))
			original, err := initial.Append(ctx, route, "actor", "layout-idem", first)
			assertError(t, err, nil)
			if original.Envelope != first || original.Route != route {
				t.Fatal("original receipt changed")
			}
			// Frozen v1 receipt key for actor and layout-idem; both layouts must use it.
			// actor 和 layout-idem 的固定 v1 回执键；两种布局必须共同使用。
			const base = "TENANT#layout-proof#"
			const receiptKey = base + "SEND#8663d44f5a2475779b30a1cc320abcf303548d198b4f85eb36073253d06731aa"
			receipt := read(receiptKey, "RECEIPT")
			if rowString(receipt, "message_id") != first.ID().String() || rowString(receipt, "intent") == "" || rowString(receipt, "body_hash") == "" {
				t.Fatal("did not commit the canonical receipt")
			}
			for _, input := range []struct {
				id    string
				exact bool
			}{{"m-layout", true}, {"m-unused", false}} {
				candidate := reissued
				if input.exact {
					candidate = first
				}
				replay, err := other.Append(ctx, route, "actor", "layout-idem", candidate)
				assertError(t, err, nil)
				if replay != original {
					t.Fatalf("cross-layout replay of %s changed receipt", input.id)
				}
			}
			conflicting := envelope(t, "m-conflict", "different", at)
			_, err = other.Append(ctx, route, "actor", "layout-idem", conflicting)
			assertError(t, err, dynamo.ErrConflict)
			for _, id := range []string{"m-unused", "m-conflict"} {
				if len(read(base+"MESSAGE#"+id, "MESSAGE")) != 0 || len(read(base+"MESSAGE#"+id, "OUTBOX")) != 0 ||
					len(read(base+"OUTBOX#"+id, "OUTBOX")) != 0 {
					t.Fatal("cross-layout replay or conflict created extra rows")
				}
			}

			messageKey, isolatedKey := base+"MESSAGE#m-layout", base+"OUTBOX#m-layout"
			outboxKey, absentKey := messageKey, isolatedKey
			if tc.initial == dynamo.OutboxLayoutV2 {
				outboxKey, absentKey = isolatedKey, messageKey
				want := map[string]string{
					"pk": isolatedKey, "sk": "OUTBOX", "schema": "nexvox-outbox-v2", "state": "pending",
					"tenant": "layout-proof", "world": "proof-world", "channel": "proof-room",
					"message_id": first.ID().String(), "accepted_at": at.Format(time.RFC3339Nano),
				}
				row := read(isolatedKey, "OUTBOX")
				if len(row) != len(want) {
					t.Fatal("v2 row is not canonical metadata only")
				}
				for key, value := range want {
					if rowString(row, key) != value {
						t.Fatalf("v2 metadata mismatch: %s", key)
					}
				}
				if len(read(isolatedKey, "MESSAGE")) != 0 || len(read(isolatedKey, "RECEIPT")) != 0 {
					t.Fatal("v2 partition contains a message or receipt")
				}
			}
			clock := func() time.Time { return at }
			worker, err := dynamo.NewLeaseRepositoryWithLayout(client, table, clock, tc.initial)
			assertError(t, err, nil)
			wrongWorker, err := dynamo.NewLeaseRepositoryWithLayout(client, table, clock, tc.other)
			assertError(t, err, nil)
			_, err = wrongWorker.Claim(ctx, route.Tenant(), first.ID(), "worker", time.Second)
			assertError(t, err, dynamo.ErrNotClaimable)
			lease, err := worker.Claim(ctx, route.Tenant(), first.ID(), "worker", time.Second)
			assertError(t, err, nil)
			assertError(t, wrongWorker.Acknowledge(ctx, lease), dynamo.ErrLeaseLost)
			assertError(t, worker.Acknowledge(ctx, lease), nil)
			if len(read(absentKey, "OUTBOX")) != 0 ||
				rowString(read(outboxKey, "OUTBOX"), "state") != "published" ||
				rowString(read(messageKey, "MESSAGE"), "body") != first.Body() ||
				!reflect.DeepEqual(read(receiptKey, "RECEIPT"), receipt) {
				t.Fatal("replay or settlement duplicated the outbox or modified immutable storage")
			}
		})
	}
}
