package dynamo

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func testHistoryAccepted(t *testing.T, id, body string, at time.Time) message.Envelope {
	t.Helper()
	e, err := message.NewEnvelope(planID(t, id), body, at)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestHistoryPointerPutMatchesReaderAndIsRepeatable(t *testing.T) {
	l := HistoryLayout{Route: planRoute(t, "tenant", "world", "shared"), Epoch: 17, Shards: 8}
	accepted := testHistoryAccepted(t, "id_M", "not present in any attribute", utcDate().In(time.FixedZone("UTC+8", 8*3600)))
	first, err := PlanHistoryPointerPut("nexvox-test", l, l.Route, 17, accepted)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := PlanHistoryPointerPut("nexvox-test", l, l.Route, 17, accepted)
	if err != nil || !reflect.DeepEqual(first, replay) {
		t.Fatal("same accepted intent changed the pointer")
	}
	key, _ := l.Key(accepted.AcceptedAt(), accepted.ID())
	if first.Put == nil || aws.ToString(first.Put.TableName) != "nexvox-test" ||
		aws.ToString(first.Put.ConditionExpression) != "attribute_not_exists(#pk)" ||
		!reflect.DeepEqual(first.Put.ExpressionAttributeNames, map[string]string{"#pk": "pk"}) ||
		first.Put.ReturnValuesOnConditionCheckFailure != types.ReturnValuesOnConditionCheckFailureNone ||
		getString(first.Put.Item, "pk") != key.PartitionKey || getString(first.Put.Item, "sk") != key.SortKey ||
		key.PartitionKey == messagePartitionKey(l.Route.Tenant(), accepted.ID()) || len(first.Put.Item) != 9 {
		t.Fatal("pointer put is not the expected conditional, distinct metadata-only append")
	}
	for _, f := range first.Put.Item {
		if s, ok := f.(*types.AttributeValueMemberS); ok && s.Value == accepted.Body() {
			t.Fatal("sensitive body copied into metadata")
		}
	}
	plans, err := l.Plan(HistoryWindow{accepted.AcceptedAt(), accepted.AcceptedAt()}, HistoryAnchor{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	read, sk, ok := readHistoryPointer(l, plans[0].Partitions[l.shard(accepted.ID())], first.Put.Item)
	if !ok || sk != key.SortKey || read.ID != accepted.ID() || !read.AcceptedAt.Equal(accepted.AcceptedAt()) {
		t.Fatal("writer metadata shape cannot be parsed by reader")
	}
	// A new candidate must not be used instead of the original resolved receipt.
	// 新候选消息不能替代已经确认的原始回执。
	newCandidate := testHistoryAccepted(t, "other", accepted.Body(), accepted.AcceptedAt().Add(time.Second))
	next, err := PlanHistoryPointerPut("nexvox-test", l, l.Route, 17, newCandidate)
	if err != nil || getString(next.Put.Item, "sk") == key.SortKey {
		t.Fatal("different accepted identity did not receive a distinct key")
	}
}

func TestHistoryPointerPutRejectsBadScopeAndEnvelope(t *testing.T) {
	l := HistoryLayout{Route: planRoute(t, "tenant", "world", "shared"), Epoch: 2, Shards: 1}
	accepted := testHistoryAccepted(t, "msg", "你好", utcDate())
	for _, tc := range []struct {
		table    string
		scope    channel.WorldChannelKey
		epoch    uint32
		accepted message.Envelope
	}{
		{"x", l.Route, 2, accepted}, {"nexvox-test", l.Route, 1, accepted},
		{"nexvox-test", channel.WorldChannelKey{}, 2, accepted},
		{"nexvox-test", planRoute(t, "Tenant", "world", "shared"), 2, accepted},
		{"nexvox-test", planRoute(t, "tenant", "elsewhere", "shared"), 2, accepted},
		{"nexvox-test", planRoute(t, "tenant", "world", "private"), 2, accepted},
		{"nexvox-test", l.Route, 2, message.Envelope{}},
		{"nexvox-test", l.Route, 2, testHistoryAccepted(t, "msg", string([]byte{255}), utcDate())},
		{"nexvox-test", l.Route, 2, testHistoryAccepted(t, "msg", strings.Repeat("x", maxBodyBytes+1), utcDate())},
		{"nexvox-test", l.Route, 2, testHistoryAccepted(t, "msg", "ok", time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC))},
	} {
		if item, err := PlanHistoryPointerPut(tc.table, l, tc.scope, tc.epoch, tc.accepted); err != ErrHistoryPlan || item.Put != nil {
			t.Fatal("invalid pointer input failed open")
		}
	}
}

func TestHistoryPointerAcceptsLargestBoundedMetadata(t *testing.T) {
	component := strings.Repeat("x", 128)
	l := HistoryLayout{Route: planRoute(t, component, component, component), Epoch: ^uint32(0), Shards: 8}
	accepted := testHistoryAccepted(t, component, strings.Repeat("x", maxBodyBytes), time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC))
	plan, err := PlanHistoryPointerPut("nexvox-test", l, l.Route, l.Epoch, accepted)
	if err != nil || len(getString(plan.Put.Item, "pk")) > historyMaxPK || len(getString(plan.Put.Item, "sk")) > historyMaxSK {
		t.Fatal("valid maximum metadata was not bounded")
	}
}
