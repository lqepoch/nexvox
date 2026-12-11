package dynamo

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func planRoute(t *testing.T, tenant, world, name string) channel.WorldChannelKey {
	t.Helper()
	a, aErr := channel.ParseTenantID(tenant)
	b, bErr := channel.ParseWorldID(world)
	c, cErr := channel.ParseChannelID(name)
	if err := errors.Join(aErr, bErr, cErr); err != nil {
		t.Fatal(err)
	}
	result, err := channel.NewWorldChannelKey(a, b, c)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func planID(t *testing.T, raw string) message.ID {
	t.Helper()
	id, err := message.ParseID(raw)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func utcDate() time.Time { return time.Date(2026, 12, 12, 0, 0, 0, 7, time.UTC) }

func TestStableHistoryPointerKeyAndIsolation(t *testing.T) {
	layout := HistoryLayout{Route: planRoute(t, "tenant-a", "world-a", "match"), Epoch: 42, Shards: 8}
	at := utcDate()
	id := planID(t, "anchor-z")
	key, err := layout.Key(at.In(time.FixedZone("UTC+8", 8*60*60)), id)
	if err != nil {
		t.Fatal(err)
	}
	const pk = "TENANT#tenant-a#HISTORY#V0000000042#WORLD#world-a#CHANNEL#match#DAY#20261212#SHARD#07"
	const sk = "AT#2026-12-12T00:00:00.000000007Z#ID#anchor-z"
	if key != (HistoryIndexKey{pk, sk}) {
		t.Fatalf("history key = %+v", key)
	}

	// Equal names and IDs must still be isolated by exact route and epoch.
	// 名称及标识相同也必须按确切路由及代次隔离。
	for _, other := range []HistoryLayout{
		{Route: planRoute(t, "tenant-b", "world-a", "match"), Epoch: 42, Shards: 8},
		{Route: planRoute(t, "tenant-a", "world-b", "match"), Epoch: 42, Shards: 8},
		{Route: planRoute(t, "tenant-a", "world-a", "match-b"), Epoch: 42, Shards: 8},
		{Route: layout.Route, Epoch: 43, Shards: 8},
	} {
		got, err := other.Key(at, id)
		if err != nil || got.PartitionKey == pk || got.SortKey != sk {
			t.Fatalf("route or epoch alias: %+v %v", got, err)
		}
	}
	preceding, err := layout.Key(at.Add(-time.Second), id)
	if err != nil || preceding.PartitionKey == key.PartitionKey ||
		!strings.Contains(preceding.PartitionKey, "#DAY#20261211#") || preceding.SortKey >= key.SortKey {
		t.Fatal("adjacent UTC day or timestamp aliases")
	}
	maxID := strings.Repeat("a", message.MaxIDBytes)
	wide := HistoryLayout{Route: planRoute(t, maxID, maxID, maxID), Epoch: math.MaxUint32, Shards: 8}
	wideKey, err := wide.Key(at, planID(t, maxID))
	if err != nil || len(wideKey.PartitionKey) >= historyMaxPK || len(wideKey.SortKey) >= historyMaxSK {
		t.Fatalf("valid maximal components exceeded key limits: %+v %v", wideKey, err)
	}
}

func TestHistoryRangeAtDayAndAnchorBoundary(t *testing.T) {
	l := HistoryLayout{Route: planRoute(t, "tenant", "world", "channel"), Epoch: 1, Shards: 8}
	midnight := utcDate().Truncate(time.Second)
	window := HistoryWindow{From: midnight.Add(-time.Nanosecond), Through: midnight.Add(time.Second)}
	anchor := HistoryAnchor{AcceptedAt: midnight, ID: planID(t, "anchor-z")}
	plan, err := l.Plan(window, anchor, 50)
	if err != nil || len(plan) != 2 || plan[0].Day != "20261212" || plan[1].Day != "20261211" {
		t.Fatalf("bad anchored day range: %+v %v", plan, err)
	}
	for i, p := range plan[0].Partitions {
		if !p.ConsistentRead || !p.Descending || p.LowerSortKey != "AT#2026-12-12T00:00:00.000000000Z#ID#" ||
			p.UpperSortKey != "AT#2026-12-12T00:00:00.000000000Z#ID#anchor-z" || !strings.HasSuffix(p.PartitionKey, fmt.Sprintf("#SHARD#%02d", i)) {
			t.Fatalf("unexpected anchor query intent: %+v", p)
		}
		if i == 7 {
			if p.DropSortKey != p.UpperSortKey || p.Limit != 52 {
				t.Fatal("actual anchor shard lacks one extra candidate and exact drop")
			}
		} else if p.DropSortKey != "" || p.Limit != 51 {
			t.Fatal("non-anchor shard allocated replay drop")
		}
	}
	for _, p := range plan[1].Partitions {
		if p.LowerSortKey != "AT#2026-12-11T23:59:59.999999999Z#ID#" ||
			p.UpperSortKey != "AT#2026-12-11T23:59:59.999999999Z#ID#~" || p.DropSortKey != "" || p.Limit != 51 {
			t.Fatalf("incorrect prior UTC day bounds: %+v", p)
		}
	}

	location := time.FixedZone("UTC+8", 8*60*60)
	again, err := l.Plan(HistoryWindow{From: window.From.In(location), Through: window.Through.In(location)},
		HistoryAnchor{AcceptedAt: anchor.AcceptedAt.In(location), ID: anchor.ID}, 50)
	if err != nil || !reflect.DeepEqual(again, plan) {
		t.Fatal("same UTC window and anchor did not reproduce the plan")
	}
	fresh, err := l.Plan(window, HistoryAnchor{}, 50)
	if err != nil || fresh[0].Partitions[0].UpperSortKey != "AT#2026-12-12T00:00:01.000000000Z#ID#~" {
		t.Fatalf("first page lost frozen upper bound: %v", err)
	}
}

func TestHistoryKeyLexicalOrderProperty(t *testing.T) {
	t.Parallel()
	const rowCount = 256
	l := HistoryLayout{Route: planRoute(t, "t", "w", "c"), Epoch: 1, Shards: 4}
	at := utcDate()
	rng := rand.New(rand.NewPCG(42, 9))
	type item struct {
		id   message.ID
		time time.Time
		key  HistoryIndexKey
	}
	var items []item
	parts := []string{"a", "a-", "a0", "A", "-", "_", "zz"}
	for i := range rowCount {
		id := planID(t, fmt.Sprintf("%s%03d", parts[i%len(parts)], i))
		when := at.Add(time.Duration(rng.IntN(12)-6) * time.Nanosecond)
		key, err := l.Key(when, id)
		if err != nil {
			t.Fatal(err)
		}
		items = append(items, item{id, when, key})
	}
	domain := append([]item(nil), items...)
	sort.Slice(domain, func(i, j int) bool {
		return domain[i].time.After(domain[j].time) ||
			(domain[i].time.Equal(domain[j].time) && domain[i].id.String() > domain[j].id.String())
	})
	sort.Slice(items, func(i, j int) bool { return items[i].key.SortKey > items[j].key.SortKey })
	for i, got := range items {
		if got.id != domain[i].id {
			t.Fatalf("sort key order diverged from reference at position %d", i)
		}
	}
}

func TestHistoryRangeMatchesReferencePredicateProperty(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(71, 27))
	center := utcDate()
	l := HistoryLayout{Route: planRoute(t, "t", "w", "route"), Epoch: 33, Shards: 8}
	for n := range 80 {
		low := center.Add(-time.Duration(rng.IntN(7*24)+1) * time.Hour)
		high := center.Add(time.Duration(rng.IntN(12)) * time.Hour)
		if high.Sub(low) > 7*24*time.Hour {
			high = low.Add(7 * 24 * time.Hour)
		}
		anchorID := planID(t, fmt.Sprintf("anchor-%d", n))
		cut := low.Add(high.Sub(low) / 2)
		window := HistoryWindow{From: low, Through: high}
		anchor := HistoryAnchor{AcceptedAt: cut, ID: anchorID}
		for _, after := range []HistoryAnchor{{}, anchor} {
			q, err := l.Plan(window, after, 10)
			if err != nil {
				t.Fatal(err)
			}
			byPK := make(map[string]HistoryPartitionPlan)
			for _, b := range q {
				for _, p := range b.Partitions {
					if _, duplicate := byPK[p.PartitionKey]; duplicate {
						t.Fatal("partition planned more than once")
					}
					byPK[p.PartitionKey] = p
				}
			}
			for _, when := range []time.Time{low.Add(-time.Nanosecond), low, low.Add(time.Nanosecond),
				cut.Add(-time.Nanosecond), cut, cut.Add(time.Nanosecond), high.Add(-time.Nanosecond), high, high.Add(time.Nanosecond)} {
				for _, id := range []message.ID{planID(t, "A"), anchorID, planID(t, "z"), planID(t, anchorID.String()+"-more")} {
					key, err := l.Key(when, id)
					if err != nil {
						t.Fatal(err)
					}
					p, found := byPK[key.PartitionKey]
					inQuery := found && key.SortKey >= p.LowerSortKey && key.SortKey <= p.UpperSortKey && key.SortKey != p.DropSortKey
					want := !when.Before(low) && !when.After(high)
					if after.ID.String() != "" {
						want = want && (when.Before(cut) || (when.Equal(cut) && id.String() < anchorID.String()))
					}
					if inQuery != want {
						t.Fatalf("range and exact predicate diverged for UTC %v, id %s, anchor %v: %+v", when, id.String(), after, p)
					}
				}
			}
		}
	}
}

func TestHistoryPlanLimitsAndMalformedInput(t *testing.T) {
	layout := HistoryLayout{Route: planRoute(t, "t", "w", "c"), Epoch: 1, Shards: 8}
	from := utcDate().Add(time.Hour)
	through := from.Add(7 * 24 * time.Hour)
	window := HistoryWindow{from, through}
	plan, err := layout.Plan(window, HistoryAnchor{}, 50)
	if err != nil || len(plan) != 8 {
		t.Fatalf("exact window cap rejected or truncated: %v %v", plan, err)
	}
	var count int
	for _, d := range plan {
		count += len(d.Partitions)
	}
	if count != 64 {
		t.Fatalf("query cap = %d; want 64", count)
	}
	id := planID(t, "test")
	for _, tc := range []struct {
		layout HistoryLayout
		window HistoryWindow
		anchor HistoryAnchor
		page   uint32
	}{
		{HistoryLayout{}, window, HistoryAnchor{}, 1},
		{HistoryLayout{Route: layout.Route, Epoch: 0, Shards: 8}, window, HistoryAnchor{}, 1},
		{HistoryLayout{Route: layout.Route, Epoch: 1, Shards: 2}, window, HistoryAnchor{}, 1},
		{layout, window, HistoryAnchor{}, 0},
		{layout, window, HistoryAnchor{}, 51},
		{layout, window, HistoryAnchor{ID: id}, 1},
		{layout, window, HistoryAnchor{AcceptedAt: from}, 1},
		{layout, window, HistoryAnchor{AcceptedAt: from.Add(-time.Nanosecond), ID: id}, 1},
		{layout, window, HistoryAnchor{AcceptedAt: through.Add(time.Nanosecond), ID: id}, 1},
		{layout, HistoryWindow{From: from, Through: through.Add(time.Nanosecond)}, HistoryAnchor{}, 1},
		{layout, HistoryWindow{From: through, Through: from}, HistoryAnchor{}, 1},
		{layout, HistoryWindow{From: time.Time{}, Through: time.Time{}}, HistoryAnchor{}, 1},
		{layout, HistoryWindow{From: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC), Through: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}, HistoryAnchor{}, 1},
	} {
		if q, err := tc.layout.Plan(tc.window, tc.anchor, tc.page); q != nil || !errors.Is(err, ErrHistoryPlan) {
			t.Fatalf("malformed or over-cap query generated keys: %+v %v", tc, err)
		}
	}
	for _, bad := range []struct {
		layout HistoryLayout
		at     time.Time
		id     message.ID
	}{
		{HistoryLayout{}, from, id},
		{layout, time.Time{}, id},
		{layout, from, message.ID{}},
		{layout, time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC), id},
	} {
		if key, err := bad.layout.Key(bad.at, bad.id); key != (HistoryIndexKey{}) || !errors.Is(err, ErrHistoryPlan) {
			t.Fatalf("malformed pointer generated a physical key: %+v %v", key, err)
		}
	}

	for _, day := range []time.Time{
		time.Date(1, time.January, 1, 0, 0, 0, 1, time.UTC),
		time.Date(9999, time.December, 31, 23, 59, 59, 999_999_999, time.UTC),
	} {
		if p, err := layout.Plan(HistoryWindow{day, day}, HistoryAnchor{}, 1); err != nil || len(p) != 1 {
			t.Fatalf("valid edge year generated an invalid UTC range: %v %v", p, err)
		}
	}
}
