package memory_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/service/history"
)

type historyAuth func(context.Context, history.Actor, channel.WorldChannelKey) error

func (f historyAuth) AuthorizeHistory(ctx context.Context, a history.Actor, route channel.WorldChannelKey) error {
	return f(ctx, a, route)
}

func historyRoute(t *testing.T, tenant, world, name string) channel.WorldChannelKey {
	t.Helper()
	a, aErr := channel.ParseTenantID(tenant)
	b, bErr := channel.ParseWorldID(world)
	c, cErr := channel.ParseChannelID(name)
	if err := errors.Join(aErr, bErr, cErr); err != nil {
		t.Fatal(err)
	}
	scope, err := channel.NewWorldChannelKey(a, b, c)
	if err != nil {
		t.Fatal(err)
	}
	return scope
}

func historyEnvelope(t *testing.T, id, text string, at time.Time) message.Envelope {
	t.Helper()
	opaque, err := message.ParseID(id)
	if err != nil {
		t.Fatal(err)
	}
	e, err := message.NewEnvelope(opaque, text, at)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func accepted(t *testing.T, repo *memory.Repository, route channel.WorldChannelKey, request, id, body string, at time.Time) message.Envelope {
	t.Helper()
	commit, err := repo.Append(t.Context(), route, "publisher", request, historyEnvelope(t, id, body, at))
	if err != nil {
		t.Fatal(err)
	}
	return commit.Envelope
}

func idStrings(rows []message.Envelope) []string {
	result := make([]string, 0, len(rows))
	for _, e := range rows {
		result = append(result, e.ID().String())
	}
	return result
}

func TestActualAcceptedHistoryThroughService(t *testing.T) {
	current := time.Unix(1_800_000_000, 530).UTC()
	firstAt := current
	sameTime := current.Add(-time.Second)
	oldAt := sameTime.Add(-time.Second)
	target := historyRoute(t, "t-a", "world-a", "channel-a")
	otherChannel := historyRoute(t, "t-a", "world-a", "channel-b")
	otherWorld := historyRoute(t, "t-a", "world-b", "channel-a")
	otherTenant := historyRoute(t, "t-b", "world-a", "channel-a")
	user := history.Actor{Tenant: target.Tenant(), Subject: "viewer-a"}
	repo, err := memory.NewRepository(memory.Config{MaxRecords: 32, MaxAttempts: 2, Now: func() time.Time { return current }})
	if err != nil {
		t.Fatal(err)
	}

	// Insert intentionally out of history order and replay one already accepted mutation.
	// 故意打乱接收顺序后写入，并重放其中一条已接收请求。
	accepted(t, repo, target, "req-old", "old", "visible oldest", oldAt)
	accepted(t, repo, target, "req-a", "a-tie", "visible tie low", sameTime)
	accepted(t, repo, otherTenant, "req-top", "latest", "different tenant", firstAt)
	accepted(t, repo, otherWorld, "req-world", "foreign-world", "different world", firstAt)
	accepted(t, repo, otherChannel, "req-channel", "foreign-channel", "different channel", firstAt)
	top := accepted(t, repo, target, "req-top", "latest", "visible latest", firstAt)
	accepted(t, repo, target, "req-z", "z-tie", "visible tie high", sameTime)
	replay := accepted(t, repo, target, "req-top", "ignored-new-id", top.Body(), firstAt.Add(time.Second))
	if replay != top {
		t.Fatal("repository history evidence did not preserve original acceptance")
	}

	shared := []channel.WorldChannelKey{target, otherTenant}
	reader, err := memory.NewHistoryReader(repo, shared)
	if err != nil {
		t.Fatal(err)
	}
	shared[0] = otherChannel
	allowed := true
	authChecks := 0
	auth := historyAuth(func(ctx context.Context, actor history.Actor, route channel.WorldChannelKey) error {
		authChecks++
		if _, ok := ctx.Deadline(); !ok || actor != user || route != target {
			t.Error("history request escaped its real authority binding")
		}
		if !allowed {
			return history.ErrNotFound
		}
		return nil
	})
	service, err := history.New(auth, reader, history.Config{
		Now: func() time.Time { return current }, DefaultPageSize: 2, MaxPageSize: 8,
		Timeout: time.Second, CursorTTL: time.Minute, CursorKey: bytes.Repeat([]byte{0x62}, 32),
	})
	if err != nil {
		t.Fatal(err)
	}
	p, err := service.List(t.Context(), user, history.Query{Route: target})
	if err != nil || !slices.Equal(idStrings(p.Messages), []string{"latest", "z-tie"}) || p.NextCursor == "" ||
		p.Messages[0] != top {
		t.Fatalf("first page did not show only actual accepted rows: %+v %v", p, err)
	}
	p.Messages[0] = message.Envelope{}
	current = current.Add(time.Second)
	accepted(t, repo, target, "req-new", "after-window", "not in previous traversal", current)
	query := history.Query{Route: target, Cursor: p.NextCursor}
	for range 2 {
		tail, err := service.List(t.Context(), user, query)
		if err != nil || !slices.Equal(idStrings(tail.Messages), []string{"a-tie", "old"}) || tail.NextCursor != "" {
			t.Fatalf("cursor did not preserve keyset and window across replay: %+v %v", tail, err)
		}
	}
	allowed = false
	if p, err := service.List(t.Context(), user, query); !errors.Is(err, history.ErrNotFound) || p.Messages != nil {
		t.Fatalf("opaque token bypassed current revocation: %+v %v", p, err)
	}
	if p, err := service.List(t.Context(), user, history.Query{Route: otherTenant, Cursor: query.Cursor}); !errors.Is(err, history.ErrNotFound) ||
		p.Messages != nil || authChecks != 4 {
		t.Fatalf("cross-tenant token escaped concealment or reached policy: %+v %v checks=%d", p, err, authChecks)
	}

	hq := history.ReadQuery{Actor: user, Route: target, Window: history.Filter{Through: current}, Limit: 3}
	first, err := reader.ReadHistory(t.Context(), hq)
	if err != nil || !slices.Equal(idStrings(first), []string{"after-window", "latest", "z-tie"}) {
		t.Fatalf("bounded newest results = %v %v", idStrings(first), err)
	}
	first[1] = message.Envelope{}
	copyAgain, err := reader.ReadHistory(t.Context(), hq)
	if err != nil || copyAgain[1] != top {
		t.Fatal("a caller mutated repository-owned content through the returned slice")
	}
}

func TestBackendFailClosedAndKeysetWindow(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	route := historyRoute(t, "t-a", "world", "shared")
	private := historyRoute(t, "t-a", "world", "private")
	foreign := historyRoute(t, "t-b", "world", "shared")
	a := history.Actor{Tenant: route.Tenant(), Subject: "reader"}
	repo, err := memory.NewRepository(memory.Config{MaxRecords: 8, MaxAttempts: 2, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	for _, routes := range [][]channel.WorldChannelKey{nil, {route, route}, {{}}} {
		if reader, err := memory.NewHistoryReader(repo, routes); reader != nil || !errors.Is(err, memory.ErrInvalid) {
			t.Fatal("invalid reader allowlist")
		}
	}
	if r, err := memory.NewHistoryReader(&memory.Repository{}, []channel.WorldChannelKey{route}); r != nil ||
		!errors.Is(err, memory.ErrInvalid) {
		t.Fatal("unconfigured repository did not fail closed")
	}
	var unconfigured *memory.HistoryReader
	if result, err := unconfigured.ReadHistory(t.Context(), history.ReadQuery{}); result != nil ||
		!errors.Is(err, memory.ErrInvalid) {
		t.Fatal("unconfigured reader did not fail closed")
	}
	r, err := memory.NewHistoryReader(repo, []channel.WorldChannelKey{route, foreign})
	if err != nil {
		t.Fatal(err)
	}
	z := accepted(t, repo, route, "key-z", "z", "larger tie", now)
	accepted(t, repo, route, "key-a", "a", "smaller tie", now)
	accepted(t, repo, private, "key-private", "secret", "must never be visible", now)
	accepted(t, repo, foreign, "key-foreign", "foreign", "in another tenant", now)
	for _, q := range []history.ReadQuery{
		{Actor: a, Route: route, Window: history.Filter{Through: now}, Limit: 0},
		{Actor: a, Route: route, Window: history.Filter{Through: now}, Limit: 1002},
		{Actor: a, Route: route, Window: history.Filter{Through: now, From: now.Add(time.Nanosecond)}, Limit: 1},
		{Actor: a, Route: route, Window: history.Filter{Through: now}, After: history.Anchor{AcceptedAt: now}, Limit: 1},
		{Actor: a, Route: route, Window: history.Filter{Through: now}, After: history.Anchor{ID: z.ID()}, Limit: 1},
		{Actor: a, Route: route, Window: history.Filter{Through: now}, After: history.Anchor{AcceptedAt: now.Add(time.Nanosecond), ID: z.ID()}, Limit: 1},
		{Actor: a, Route: private, Window: history.Filter{Through: now}, Limit: 1},
		{Actor: a, Route: foreign, Window: history.Filter{Through: now}, Limit: 1},
	} {
		if found, err := r.ReadHistory(t.Context(), q); found != nil || !errors.Is(err, memory.ErrInvalid) {
			t.Fatalf("invalid or unlisted query reached stored rows: %+v %+v %v", q, found, err)
		}
	}
	q := history.ReadQuery{Actor: a, Route: route, Window: history.Filter{From: now, Through: now},
		After: history.Anchor{AcceptedAt: now, ID: z.ID()}, Limit: 1}
	result, err := r.ReadHistory(t.Context(), q)
	if err != nil || !slices.Equal(idStrings(result), []string{"a"}) {
		t.Fatalf("inclusive window/exclusive tie boundary = %v %v", idStrings(result), err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if found, err := r.ReadHistory(ctx, q); found != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled reader produced output: %v %v", found, err)
	}
}

func TestHistoryConcurrentAcceptanceAndReads(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	route := historyRoute(t, "tenant", "world", "general")
	repo, err := memory.NewRepository(memory.Config{MaxRecords: 256, MaxAttempts: 2, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	r, err := memory.NewHistoryReader(repo, []channel.WorldChannelKey{route})
	if err != nil {
		t.Fatal(err)
	}
	q := history.ReadQuery{Actor: history.Actor{Tenant: route.Tenant(), Subject: "viewer"},
		Route: route, Window: history.Filter{Through: now}, Limit: 7}
	var counter atomic.Int64
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 30 {
				i := counter.Add(1)
				id := fmt.Sprintf("id-%03d", i)
				opaque, err := message.ParseID(id)
				if err != nil {
					t.Error(err)
					return
				}
				e, err := message.NewEnvelope(opaque, "accepted", now.Add(-time.Duration(i%3)*time.Second))
				if err != nil {
					t.Error(err)
					return
				}
				if _, err := repo.Append(t.Context(), route, "writer", id, e); err != nil {
					t.Errorf("append: %v", err)
					return
				}
			}
		})
	}
	for range 4 {
		wg.Go(func() {
			for range 30 {
				rows, err := r.ReadHistory(t.Context(), q)
				if err != nil || len(rows) > q.Limit || !slices.IsSortedFunc(rows, func(a, b message.Envelope) int {
					if rank := b.AcceptedAt().Compare(a.AcceptedAt()); rank != 0 {
						return rank
					}
					return strings.Compare(b.ID().String(), a.ID().String())
				}) {
					t.Errorf("non-coherent accepted history: %v %v", idStrings(rows), err)
					return
				}
			}
		})
	}
	wg.Wait()
	final, err := r.ReadHistory(t.Context(), q)
	if err != nil || !slices.Equal(idStrings(final), []string{"id-120", "id-117", "id-114", "id-111", "id-108", "id-105", "id-102"}) {
		t.Fatalf("bounded heap did not retain the newest records: %v %v", idStrings(final), err)
	}
}
