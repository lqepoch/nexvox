package history

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type durableFunc func(context.Context, DurableQuery) (DurablePage, error)

func (f durableFunc) ReadDurableHistory(ctx context.Context, q DurableQuery) (DurablePage, error) {
	return f(ctx, q)
}

func TestDurableContinuationNeverRebindsStaleAuthority(t *testing.T) {
	now := sampleTime()
	cfg := config(func() time.Time { return now })
	route := scope(t, "tenant", "shared")
	actor := Actor{route.Tenant(), "actor"}
	initial := AuthorityBinding{1, 2}
	current := initial
	checked, reads := 0, 0
	revoked := false
	fail := error(nil)
	expectedWindow := Filter{From: now.Add(-time.Hour), Through: now}
	authorize := authFunc(func(context.Context, Actor, channel.WorldChannelKey) error { checked++; return nil })
	read := durableFunc(func(_ context.Context, q DurableQuery) (DurablePage, error) {
		if q.Actor != actor || q.Route != route || q.Limit != 2 || q.Window != expectedWindow {
			t.Fatalf("unexpected query %+v", q)
		}
		if q.After.ID.String() != "" {
			if q.Prior != initial {
				t.Fatalf("cursor rebound: %+v", q.Prior)
			}
			if q.Prior != current {
				return DurablePage{}, ErrInvalid
			}
		} else if q.Prior != (AuthorityBinding{}) {
			t.Fatalf("unexpected initial authority: %+v", q.Prior)
		}
		reads++
		rows := []message.Envelope{row(t, "first", "private fixture", now.Add(-2*time.Second))}
		if revoked || fail != nil {
			if revoked {
				return DurablePage{Messages: rows}, ErrDenied
			}
			return DurablePage{Messages: rows}, fail
		}
		if q.After.ID.String() != "" {
			return DurablePage{Messages: []message.Envelope{row(t, "older", "public fixture", now.Add(-3*time.Second))}}, nil
		}
		return DurablePage{Messages: rows, Next: initial}, nil
	})
	s, err := NewDurable(authorize, read, cfg, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	q := Query{Route: route, PageSize: 1}
	p, err := s.List(ctx, actor, q)
	if err != nil || p.NextCursor == "" {
		t.Fatalf("first page: %+v %v", p, err)
	}
	q.Cursor = p.NextCursor
	p, err = s.List(ctx, actor, q)
	if err != nil || len(p.Messages) != 1 || p.Messages[0].ID().String() != "older" || p.NextCursor != "" {
		t.Fatalf("page two: %+v %v", p, err)
	}
	current.Revision++
	p, err = s.List(ctx, actor, q)
	if !errors.Is(err, ErrInvalid) || len(p.Messages) != 0 || p.NextCursor != "" || reads != 2 || checked != 3 {
		t.Fatalf("stale reached storage or emitted a page: %+v %v, reads=%d checked=%d", p, err, reads, checked)
	}
	current = initial
	revoked = true
	p, err = s.List(ctx, actor, q)
	if err != ErrNotFound || len(p.Messages) != 0 || p.NextCursor != "" {
		t.Fatalf("revocation exposed: %+v %v", p, err)
	}
	revoked = false
	fail = errors.New("fixture-only storage detail")
	p, err = s.List(ctx, actor, q)
	if err != ErrUnavailable || len(p.Messages) != 0 || p.NextCursor != "" {
		t.Fatalf("storage failure exposed: %+v %v", p, err)
	}
}

func TestDurableAndMemoryCursorModesNeverMix(t *testing.T) {
	now := sampleTime()
	cfg := config(func() time.Time { return now })
	route := scope(t, "tenant", "shared")
	actor := Actor{route.Tenant(), "actor"}
	rows := []message.Envelope{row(t, "new", "a", now), row(t, "old", "b", now.Add(-time.Second))}
	mem := listService(t, authFunc(allow), readerFunc(func(_ context.Context, q ReadQuery) ([]message.Envelope, error) {
		if q.After.ID.String() != "" {
			return rows[1:], nil
		}
		return rows, nil
	}), cfg)
	durable, err := NewDurable(authFunc(allow), durableFunc(func(_ context.Context, q DurableQuery) (DurablePage, error) {
		if q.After.ID.String() != "" {
			t.Fatal("foreign token got through to durable reader")
		}
		return DurablePage{Messages: rows[:1], Next: AuthorityBinding{2, 3}}, nil
	}), cfg, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	q := Query{Route: route, PageSize: 1}
	legacy, err := mem.List(ctx, actor, q)
	if err != nil || legacy.NextCursor == "" {
		t.Fatalf("memory fixture: %+v %v", legacy, err)
	}
	backed, err := durable.List(ctx, actor, q)
	if err != nil || backed.NextCursor == "" {
		t.Fatalf("durable fixture: %+v %v", backed, err)
	}
	q.Cursor = legacy.NextCursor
	if _, err := durable.List(ctx, actor, q); err != ErrInvalid {
		t.Fatalf("accepted memory token: %v", err)
	}
	if _, err := mem.List(ctx, actor, q); err != nil {
		t.Fatalf("rejected valid memory token: %v", err)
	}
	q.Cursor = backed.NextCursor
	if _, err := mem.List(ctx, actor, q); err != ErrInvalid {
		t.Fatalf("accepted durable token: %v", err)
	}
}
