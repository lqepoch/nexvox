package centrifuge

import (
	"context"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestTradeHistoryRechecksExactPermitAfterOwnedRead(t *testing.T) {
	route, err := parseTypedTopic(tradeFixtureTopic)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		topic      string
		filter     upstream.HistoryFilter
		cancelRead bool
		revoke     bool
		wantReads  int
		wantChecks int
		allow      bool
	}{
		{name: "explicit empty result", topic: tradeFixtureTopic, filter: upstream.HistoryFilter{Limit: 1}, wantReads: 1, wantChecks: 2, allow: true},
		{name: "authority changed inside reader", topic: tradeFixtureTopic, filter: upstream.HistoryFilter{Limit: 1}, revoke: true, wantReads: 1, wantChecks: 2},
		{name: "canceled reader never releases result", topic: tradeFixtureTopic, filter: upstream.HistoryFilter{Limit: 1}, cancelRead: true, wantReads: 1, wantChecks: 1},
		{name: "other route", topic: "v1:tr:team-b:primary:general"},
		{name: "cursor", topic: tradeFixtureTopic, filter: upstream.HistoryFilter{Since: &upstream.StreamPosition{}}},
		{name: "reverse", topic: tradeFixtureTopic, filter: upstream.HistoryFilter{Reverse: true}},
		{name: "over limit", topic: tradeFixtureTopic, filter: upstream.HistoryFilter{Limit: 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			actor := Subject{TenantID: "team-a", UserID: "same-user", ExpiresAt: time.Now().Add(time.Minute)}
			checks, reads, revision := 0, 0, 4
			cfg := TradeHistoryConfig{Route: route, Size: 2, TTL: time.Second, Authorize: func(op context.Context, s Subject, k channel.RoutingKey) (func(context.Context) error, error) {
				if op != ctx || s != actor || k != route {
					t.Fatal("wrong authorization inputs")
				}
				checks++
				witness := revision
				return func(after context.Context) error {
					checks++
					if after != ctx || reads != 1 || witness != revision {
						return upstream.ErrorPermissionDenied
					}
					return nil
				}, nil
			}}
			reply, err := readTradeHistory(ctx, cfg, actor, upstream.HistoryEvent{Channel: tc.topic, Filter: tc.filter}, nil, func(topic string, filter upstream.HistoryFilter) (upstream.HistoryResult, error) {
				if topic != tc.topic || filter != tc.filter || checks != 1 {
					t.Fatal("unapproved or changed history query reached ownership")
				}
				reads++
				if tc.revoke {
					revision++
				}
				if tc.cancelRead {
					cancel()
				}
				result := upstream.HistoryResult{}
				if tc.revoke || tc.cancelRead {
					result.Publications = []*upstream.Publication{{Data: []byte(`{"hidden":true}`)}}
				}
				return result, nil
			})
			if reads != tc.wantReads || checks != tc.wantChecks {
				t.Fatalf("wrong order/count: reads=%d checks=%d", reads, checks)
			}
			if tc.allow {
				if err != nil || reply.Result == nil || len(reply.Result.Publications) != 0 {
					t.Fatal("empty success must bypass fallback read")
				}
			} else if err != upstream.ErrorPermissionDenied || reply.Result != nil {
				t.Fatal("unverified history was released")
			}
		})
	}
}

func TestTradeHistoryAgeBoundDuringAnActiveStream(t *testing.T) {
	now := time.Unix(1800000000, 0)
	old := &upstream.Publication{Time: now.Add(-time.Second).UnixMilli()}
	fresh := &upstream.Publication{Time: now.Add(-time.Millisecond).UnixMilli()}
	input := upstream.HistoryResult{Publications: []*upstream.Publication{old, fresh}}
	got, ok := filterTradeHistoryAge(input, now, time.Second)
	if !ok || len(got.Publications) != 1 || got.Publications[0] != fresh ||
		len(input.Publications) != 2 || input.Publications[0] != old {
		t.Fatal("exact TTL was not applied independently of stream activity")
	}
	if _, ok := filterTradeHistoryAge(upstream.HistoryResult{Publications: []*upstream.Publication{{Time: now.Add(time.Millisecond).UnixMilli()}}}, now, time.Second); ok {
		t.Fatal("future memory-broker timestamp accepted")
	}
}

func TestTradeHistoryOperationBudgetStaysAfterAuthorityAndBeforeProvider(t *testing.T) {
	key, err := parseTypedTopic(tradeFixtureTopic)
	if err != nil {
		t.Fatal(err)
	}
	subject := Subject{TenantID: "team-a", UserID: "one-account", ExpiresAt: time.Now().Add(time.Minute)}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	bucket := &operationBucket{limit: OperationLimit{Rate: 1, Interval: time.Minute}}
	var reads, checks int
	authorized := false
	cfg := TradeHistoryConfig{Route: key, Size: 1, TTL: time.Minute, Authorize: func(context.Context, Subject, channel.RoutingKey) (func(context.Context) error, error) {
		checks++
		if !authorized {
			return nil, upstream.ErrorPermissionDenied
		}
		return func(context.Context) error { return nil }, nil
	}}
	event := upstream.HistoryEvent{Channel: tradeFixtureTopic, Filter: upstream.HistoryFilter{Limit: 1}}
	reader := func(string, upstream.HistoryFilter) (upstream.HistoryResult, error) {
		reads++
		return upstream.HistoryResult{}, nil
	}
	if got, err := readTradeHistory(ctx, cfg, subject, event, bucket, reader); err != upstream.ErrorPermissionDenied || got.Result != nil || reads != 0 {
		t.Fatal("policy denial was masked or reached provider")
	}
	authorized = true
	if got, err := readTradeHistory(ctx, cfg, subject, event, bucket, reader); err != nil || got.Result == nil || reads != 1 {
		t.Fatal("initial denial consumed the authorized token or left a fallback result")
	}
	if got, err := readTradeHistory(ctx, cfg, subject, event, bucket, reader); err != upstream.ErrorTooManyRequests || got.Result != nil || reads != 1 || checks != 3 {
		t.Fatal("exhausted authorized read did not stop before provider")
	}
	authorized = false
	if got, err := readTradeHistory(ctx, cfg, subject, event, bucket, reader); err != upstream.ErrorPermissionDenied || got.Result != nil || reads != 1 || checks != 4 {
		t.Fatal("exhausted bucket overrode the authoritative concealed denial")
	}
}
