package memory

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

func TestWorldHistoryEditAtomicRevisionAndIndependentOriginal(t *testing.T) {
	key := route(t, "tenant", "world", "channel")
	other := route(t, "tenant", "world", "other")
	actor := history.Actor{Tenant: key.Tenant(), Subject: "author"}
	viewer := history.Actor{Tenant: key.Tenant(), Subject: "reader"}
	now := time.Unix(1000, 0).UTC()
	expires := now.Add(time.Minute)
	r, err := NewRepository(Config{MaxRecords: 8, MaxAttempts: 2, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.NewWorldBookmark(WorldBookmarkGrant{Route: key, Actor: viewer, Expires: expires}); err != nil {
		t.Fatal(err)
	}
	edit, err := r.NewWorldHistoryEdit(WorldBookmarkGrant{Route: key, Actor: actor, Expires: expires})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	id, _ := message.ParseID("ours")
	e, _ := message.NewEnvelope(id, "original", now)
	if _, err := r.Append(ctx, key, actor.Subject, "original", e); err != nil {
		t.Fatal(err)
	}
	if _, err := edit.Replace(ctx, actor, key, id, 0, "pending"); err != ErrConflict {
		t.Fatal("pending edit admitted", err)
	}
	if _, _, err := edit.Read(ctx, viewer, key, id); err != history.ErrNotFound {
		t.Fatal("pending read escaped projection", err)
	}
	claims, err := r.ClaimDue(ctx, key.Tenant(), "worker", 1, time.Second)
	if err != nil || len(claims) != 1 {
		t.Fatal("claim missing", err)
	}
	if _, err := edit.Replace(ctx, actor, key, id, 0, "leased"); err != ErrConflict {
		t.Fatal("leased edit admitted", err)
	}
	if err := r.Acknowledge(ctx, claims[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := edit.Replace(ctx, actor, other, id, 0, "foreign"); err != history.ErrNotFound {
		t.Fatal("modified route reached overlay", err)
	}
	if rev, body, err := edit.Read(ctx, viewer, key, id); rev != 0 || body != "" || err != nil {
		t.Fatal("untouched original is not a replacement", err)
	}
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for _, body := range []string{"winner one", "winner two"} {
		wg.Go(func() { _, err := edit.Replace(ctx, actor, key, id, 0, body); results <- err })
	}
	wg.Wait()
	close(results)
	okCount, conflicts := 0, 0
	for err := range results {
		switch err {
		case nil:
			okCount++
		case ErrConflict:
			conflicts++
		default:
			t.Fatal(err)
		}
	}
	if okCount != 1 || conflicts != 1 {
		t.Fatal("CAS did not choose exactly one replacement")
	}
	if rev, body, err := edit.Read(ctx, viewer, key, id); rev != 1 || (body != "winner one" && body != "winner two") || err != nil {
		t.Fatal("winning revision not visible", err)
	}
	if res, err := r.Append(ctx, key, actor.Subject, "original", e); err != nil || res.Envelope != e {
		t.Fatal("overlay changed original acceptance", err)
	}
	if got, found, err := r.Lookup(ctx, key.Tenant(), id); err != nil || !found || got.Envelope != e || got.State != Published {
		t.Fatal("overlay changed original outbox", err)
	}
	if claims, err := r.ClaimDue(ctx, key.Tenant(), "worker", 1, time.Second); err != nil || len(claims) != 0 {
		t.Fatal("edit enqueued another frame", err)
	}
	now = expires
	if _, _, err := edit.Read(ctx, viewer, key, id); err != history.ErrNotFound {
		t.Fatal("expired viewer got replacement", err)
	}
	if _, err := edit.Replace(ctx, actor, key, id, 1, "late"); err != history.ErrNotFound {
		t.Fatal("expired author edited", err)
	}
}
