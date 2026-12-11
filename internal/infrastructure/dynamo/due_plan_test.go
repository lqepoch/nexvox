package dynamo

import (
	"errors"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func testDueTenant(t *testing.T, raw string) channel.TenantID {
	t.Helper()
	id, err := channel.ParseTenantID(raw)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func testDueID(t *testing.T, raw string) message.ID {
	t.Helper()
	id, err := message.ParseID(raw)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestDuePlannerFairnessAndAdmission(t *testing.T) {
	a, b := testDueTenant(t, "tenant-a"), testDueTenant(t, "tenant-b")
	all := []dueConfig{{a, 1, 16}, {a, 2, 16}, {b, 1, 1}}
	p, err := newDuePlanner([32]byte{1}, all)
	if err != nil {
		t.Fatal(err)
	}
	batch, cursor, err := p.turn(0, maxDueBatch)
	if err != nil || len(batch) != 4 || batch[1].config.tenant != b {
		t.Fatalf("no fair tenant turn: %v %v", batch, err)
	}
	seen := make(map[dueLane]bool)
	for range len(p.lanes) {
		batch, next, err := p.turn(cursor, 1)
		if err != nil || len(batch) != 1 || seen[batch[0]] {
			t.Fatalf("invalid lane cycle or repeat: %v %v", batch, err)
		}
		seen[batch[0]] = true
		cursor = next
	}
	if cursor != maxDueBatch || len(seen) != 33 {
		t.Fatal("bounded walk lost a lane")
	}

	for _, bad := range [][]dueConfig{nil, {{a, 1, 0}}, {{a, 1, 17}}, {{a, 0, 1}}, {{a, 1, 1}, {a, 3, 1}}, {{a, 2, 1}, {a, 2, 1}}, {{a, 1, 1}, {a, 2, 1}, {a, 3, 1}}, make([]dueConfig, 129)} {
		if _, err := newDuePlanner([32]byte{1}, bad); !errors.Is(err, errDuePlan) {
			t.Fatalf("admitted invalid config: %v", bad)
		}
	}
	if _, err := newDuePlanner([32]byte{}, all); !errors.Is(err, errDuePlan) {
		t.Fatal("empty secret accepted")
	}
	for _, pair := range [][2]int{{0, 0}, {0, 5}, {-1, 1}, {len(p.lanes), 1}} {
		if _, _, err := p.turn(pair[0], pair[1]); !errors.Is(err, errDuePlan) {
			t.Fatal("invalid round-robin input")
		}
	}
}

func TestDueScheduleMarkerAndAuthenticatedResume(t *testing.T) {
	a, b := dueConfig{testDueTenant(t, "Tenant-a"), 1, 7}, dueConfig{testDueTenant(t, "tenant-a"), 1, 7}
	c := dueConfig{a.tenant, 2, 7}
	p, err := newDuePlanner([32]byte{1}, []dueConfig{a, b, c})
	if err != nil {
		t.Fatal(err)
	}
	id := testDueID(t, "msg_Z")
	at := time.Unix(1730000000, 999999999)
	l, k, err := p.markerKey(a, id, at)
	if err != nil || duePK(l)[:len("TENANT#Tenant-a#DUE#1#")] != "TENANT#Tenant-a#DUE#1#" ||
		k != "1730000000999999999#msg_Z" {
		t.Fatalf("unexpected due key %v %q %v", l, k, err)
	}
	nextLane, nextKey, err := p.markerKey(a, id, at.Add(time.Nanosecond))
	if err != nil || nextLane != l || nextKey <= k {
		t.Fatal("retry/expiry time changed shard or lost ordering")
	}
	page, err := p.page(l, at, 1)
	if err != nil || !(k < page.upper && nextKey > page.upper) || page.limit != 64 {
		t.Fatal("cutoff not inclusive and bounded")
	}

	checkpoint, err := p.seal(page, page.partition, k)
	if err != nil {
		t.Fatal(err)
	}
	resumed, err := p.resume(page, checkpoint)
	if err != nil || resumed.after != k || resumed.upper != page.upper {
		t.Fatal("did not resume exact shape")
	}
	bl, _, _ := p.markerKey(b, id, at)
	cl, _, _ := p.markerKey(c, id, at)
	if duePK(bl) == duePK(l) || duePK(cl) == duePK(l) {
		t.Fatal("tenant or version alias")
	}
	bpage, _ := p.page(bl, at, 1)
	cpage, _ := p.page(cl, at, 1)
	epage, _ := p.page(l, at, 2)
	tpage, _ := p.page(l, at.Add(time.Second), 1)
	for _, bad := range []duePage{bpage, cpage, epage, tpage, resumed, {}} {
		if _, err := p.resume(bad, checkpoint); !errors.Is(err, errDuePlan) {
			t.Fatal("accepted wrong pagination scope or non-progress")
		}
	}
	for _, badKey := range []string{"", nextKey, "+730000000999999999#msg_Z", "1730000000999999999#shadow#nested"} {
		if _, err := p.seal(page, page.partition, badKey); !errors.Is(err, errDuePlan) {
			t.Fatal("accepted malformed cursor")
		}
	}
	if _, err := p.seal(page, bpage.partition, k); !errors.Is(err, errDuePlan) {
		t.Fatal("accepted wrong cursor partition")
	}
	forged := checkpoint
	forged.mac[0] ^= 1
	if _, err := p.resume(page, forged); !errors.Is(err, errDuePlan) {
		t.Fatal("accepted forged checkpoint")
	}
	other, _ := newDuePlanner([32]byte{2}, []dueConfig{a, b, c})
	if _, err := other.resume(page, checkpoint); !errors.Is(err, errDuePlan) {
		t.Fatal("accepted checkpoint with different key")
	}
}

func TestDueTimeBounds(t *testing.T) {
	max := time.Unix(0, dueMaxNanos)
	for _, bad := range []time.Time{{}, time.Unix(-1, 999999999), max.Add(time.Nanosecond), time.Date(2500, 1, 1, 0, 0, 0, 0, time.UTC)} {
		if _, err := dueNanos(bad); !errors.Is(err, errDuePlan) {
			t.Fatalf("accepted overflow timestamp %s", bad)
		}
	}
	for _, ns := range []int64{0, 1, dueMaxNanos} {
		if got, err := dueNanos(time.Unix(0, ns)); err != nil || got != ns {
			t.Fatalf("time round trip: %d %v", got, err)
		}
	}
}
