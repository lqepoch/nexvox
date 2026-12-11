package historyroute

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/durablehistory"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
	"github.com/lqepoch/nexvox/internal/service/wakeup"
)

func TestAdvisoryHintCannotAuthorizeScopedDurableBodyPull(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	target := scope(t, "tenant-a", "shared")
	other := scope(t, "tenant-b", "shared")
	actor := history.Actor{Tenant: target.Tenant(), Subject: "member"}
	now := time.Unix(1800000000, 0).UTC()
	newID, err := message.ParseID("newer")
	if err != nil {
		t.Fatal(err)
	}
	oldID, err := message.ParseID("older")
	if err != nil {
		t.Fatal(err)
	}
	fixture := &durableWireFixture{route: target,
		scope: durablehistory.Scope{Route: target, Binding: durablehistory.Binding{Epoch: 1},
			Retained: history.Filter{From: now.Add(-time.Hour), Through: now}},
		records: []durablehistory.Candidate{
			{ID: newID, AcceptedAt: now.Add(-time.Second)}, {ID: oldID, AcceptedAt: now.Add(-2 * time.Second)},
		}}
	fixture.revision.Store(1)
	clock := func() time.Time { return now }
	reader, err := durablehistory.New([]channel.WorldChannelKey{target}, fixture, fixture, fixture, clock)
	if err != nil {
		t.Fatal(err)
	}
	service, err := history.NewDurable(historyPolicy(func(ctx context.Context, a history.Actor, r channel.WorldChannelKey) error {
		_, err := fixture.Authorize(ctx, a, r)
		return err
	}), durableReaderPort{reader}, history.Config{Now: clock, DefaultPageSize: 1, MaxPageSize: 8, Timeout: time.Second, CursorTTL: time.Minute,
		CursorKey: bytes.Repeat([]byte{0x6d}, 32)}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	// A currently authorized pull succeeds without any hint or wakeup queue.
	// 当前获授权的拉取不依赖任何提示或唤醒队列。
	query := history.Query{Route: target, PageSize: 1}
	baseline, err := service.List(ctx, actor, query)
	if err != nil || len(baseline.Messages) != 1 || baseline.Messages[0].Body() != "synthetic protected body" || baseline.NextCursor == "" {
		t.Fatalf("authorized baseline failed: %v", err)
	}
	queue, err := wakeup.New(2, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	targetScope := wakeup.Scope{Route: target, Recipient: actor.Subject}
	original, err := queue.Register(targetScope)
	if err != nil {
		t.Fatal(err)
	}
	otherLease, err := queue.Register(wakeup.Scope{Route: other, Recipient: actor.Subject})
	if err != nil {
		t.Fatal(err)
	}
	receive := func(l *wakeup.Lease) {
		t.Helper()
		if queue.Offer(l, now) != wakeup.Queued || queue.Take(l, now) != wakeup.Ready {
			t.Fatal("fixture did not consume a real generic hint")
		}
	}
	receive(original)
	receive(otherLease)

	// Revoke after delivery of the generic hint; the pull still hits current
	// authority, not the hint or the existence of a previous successful pull.
	// 通用提示已消费后撤销权限；拉取仍检查当前权限，不依赖提示或以前的拉取结果。
	fixture.revoke.Store(true)
	fixture.revision.Store(2)
	if !queue.Invalidate(original) {
		t.Fatal("did not retire old hint scope")
	}
	replacement, err := queue.Register(targetScope)
	if err != nil {
		t.Fatal(err)
	}
	if queue.Offer(original, now) != wakeup.Invalidated || queue.Take(replacement, now) != wakeup.Empty {
		t.Fatal("old registration populated replacement")
	}
	// Intentionally issue even a new generic hint while authority is denied.
	// 故意在无访问权限时发出新通用提示。
	receive(replacement)
	pointers, bodies := fixture.pointers.Load(), fixture.bodies.Load()
	reject := func(a history.Actor, q history.Query, want error) {
		t.Helper()
		got, err := service.List(ctx, a, q)
		if err != want || len(got.Messages) != 0 || got.NextCursor != "" ||
			fixture.pointers.Load() != pointers || fixture.bodies.Load() != bodies {
			t.Fatalf("rejected pull exposed state or touched storage: %v", err)
		}
	}
	reject(actor, query, history.ErrNotFound)
	query.Cursor = baseline.NextCursor
	reject(actor, query, history.ErrNotFound)
	reject(history.Actor{Tenant: other.Tenant(), Subject: actor.Subject}, query, history.ErrNotFound)

	// Current permission can be restored independently of hint registration,
	// but cannot restore a continuation minted under the previous revision.
	// 当前权限可独立恢复，但不能恢复旧版本签发的续页游标。
	fixture.revoke.Store(false)
	receive(replacement)
	reject(actor, query, history.ErrInvalid)
}
