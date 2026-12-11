package history

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type authFunc func(context.Context, Actor, channel.WorldChannelKey) error
type readerFunc func(context.Context, ReadQuery) ([]message.Envelope, error)

func (f authFunc) AuthorizeHistory(ctx context.Context, actor Actor, key channel.WorldChannelKey) error {
	return f(ctx, actor, key)
}
func (f readerFunc) ReadHistory(ctx context.Context, q ReadQuery) ([]message.Envelope, error) {
	return f(ctx, q)
}

func scope(t *testing.T, tenant, topic string) channel.WorldChannelKey {
	t.Helper()
	a, aerr := channel.ParseTenantID(tenant)
	b, berr := channel.ParseWorldID("world-one")
	c, cerr := channel.ParseChannelID(topic)
	if err := errors.Join(aerr, berr, cerr); err != nil {
		t.Fatal(err)
	}
	key, err := channel.NewWorldChannelKey(a, b, c)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func row(t *testing.T, id, body string, accepted time.Time) message.Envelope {
	t.Helper()
	key, err := message.ParseID(id)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := message.NewEnvelope(key, body, accepted)
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

func config(clock func() time.Time) Config {
	return Config{
		DefaultPageSize: 2, MaxPageSize: 10, Timeout: time.Second,
		CursorTTL: time.Minute, CursorKey: bytes.Repeat([]byte{0x39}, 32), Now: clock,
	}
}

func listService(t *testing.T, auth Authorizer, read Reader, cfg Config) *Service {
	t.Helper()
	s, err := New(auth, read, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func sampleTime() time.Time { return time.Unix(1_800_000_000, 123).UTC() }

func allow(context.Context, Actor, channel.WorldChannelKey) error { return nil }

func ids(p Page) []string {
	values := make([]string, 0, len(p.Messages))
	for _, e := range p.Messages {
		values = append(values, e.ID().String())
	}
	return values
}

func TestWindowLookaheadAndStableTieBreak(t *testing.T) {
	route := scope(t, "private-tenant", "general")
	actor := Actor{Tenant: route.Tenant(), Subject: "private-actor"}
	initial := sampleTime()
	now := initial
	equalAt := initial.Add(-time.Second)
	olderAt := equalAt.Add(-time.Second)
	rows := []message.Envelope{
		row(t, "z-public", "match", equalAt),
		row(t, "a-public", "match", equalAt),
		row(t, "older", "match", olderAt),
		row(t, "before-window", "excluded", olderAt.Add(-time.Nanosecond)),
	}
	var queries []ReadQuery
	service := listService(t, authFunc(allow), readerFunc(func(ctx context.Context, q ReadQuery) ([]message.Envelope, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("reader received no operation deadline")
		}
		queries = append(queries, q)
		var out []message.Envelope
		for _, entry := range rows {
			at := entry.AcceptedAt()
			if !inWindow(at, q.Window) || (q.After.ID.String() != "" && (at.After(q.After.AcceptedAt) ||
				(at.Equal(q.After.AcceptedAt) && entry.ID().String() >= q.After.ID.String()))) {
				continue
			}
			out = append(out, entry)
			if len(out) == q.Limit {
				break
			}
		}
		return out, nil
	}), config(func() time.Time { return now }))
	q := Query{Route: route, Filter: Filter{From: olderAt, Through: initial.Add(time.Second)}}
	first, err := service.List(t.Context(), actor, q)
	if err != nil || !slices.Equal(ids(first), []string{"z-public", "a-public"}) || first.NextCursor == "" {
		t.Fatalf("first page = %+v (%v)", first, err)
	}
	decoded, err := base64.RawURLEncoding.DecodeString(first.NextCursor)
	if err != nil {
		t.Fatal(err)
	}
	for _, private := range []string{actor.Tenant.String(), actor.Subject, route.Channel().String(), "a-public"} {
		if bytes.Contains(decoded, []byte(private)) {
			t.Fatal("cursor exposed opaque scope or anchor bytes")
		}
	}

	// Newer arrivals must not move the initial time boundary on later pages.
	// 后续收到的新记录不得改变第一页固定的时间上限。
	now = initial.Add(2 * time.Second)
	rows = append([]message.Envelope{row(t, "new", "excluded", now)}, rows...)
	q.Cursor = first.NextCursor
	q.PageSize = 2
	for range 2 {
		last, err := service.List(t.Context(), actor, q)
		if err != nil || !slices.Equal(ids(last), []string{"older"}) || last.NextCursor != "" {
			t.Fatalf("last or replayed page = %+v (%v)", last, err)
		}
	}
	if len(queries) != 3 || queries[0].Actor != actor || queries[0].Route != route ||
		queries[0].Limit != 3 || !queries[0].Window.Through.Equal(initial) ||
		!queries[1].Window.Through.Equal(initial) || !queries[1].After.AcceptedAt.Equal(equalAt) ||
		queries[1].After.ID.String() != "a-public" {
		t.Fatalf("incorrect window, lookahead, actor, or tie-break: %+v", queries)
	}
}

func TestAuthorizationBeforeCursorAndReader(t *testing.T) {
	now := sampleTime()
	route := scope(t, "tenant-a", "topic")
	foreign := scope(t, "tenant-b", "topic")
	actor := Actor{Tenant: route.Tenant(), Subject: "viewer"}
	var authCalls, reads int
	var result error
	s := listService(t, authFunc(func(_ context.Context, got Actor, key channel.WorldChannelKey) error {
		authCalls++
		if got != actor || key != route {
			t.Fatal("unexpected actor or route reached authority")
		}
		return result
	}), readerFunc(func(context.Context, ReadQuery) ([]message.Envelope, error) {
		reads++
		return []message.Envelope{row(t, "b", "one", now), row(t, "a", "two", now)}, nil
	}), config(func() time.Time { return now }))
	page, err := s.List(t.Context(), actor, Query{Route: route, PageSize: 1})
	if err != nil || page.NextCursor == "" || reads != 1 || authCalls != 1 {
		t.Fatalf("valid first page did not produce bound cursor: %v", err)
	}
	for _, check := range []struct {
		route    channel.WorldChannelKey
		token    string
		auth     error
		expected error
	}{
		{foreign, page.NextCursor, nil, ErrNotFound},
		{route, page.NextCursor, ErrNotFound, ErrNotFound},
		{route, "malformed*cursor", ErrNotFound, ErrNotFound},
		{route, page.NextCursor, ErrDenied, ErrDenied},
		{route, page.NextCursor, errors.New("internal authority data"), ErrUnavailable},
	} {
		result = check.auth
		got, err := s.List(t.Context(), actor, Query{Route: check.route, PageSize: 1, Cursor: check.token})
		if !errors.Is(err, check.expected) || got.Messages != nil || got.NextCursor != "" {
			t.Fatalf("authority failure returned a page or wrong public status: %+v %v", got, err)
		}
	}
	if reads != 1 || authCalls != 5 {
		t.Fatalf("cross tenant or revoked cursor reached reader: reads=%d, auth=%d", reads, authCalls)
	}
}

func TestCursorScopeTamperExpiryAndMalformed(t *testing.T) {
	initial := sampleTime()
	now := initial
	route := scope(t, "tenant", "original")
	actor := Actor{Tenant: route.Tenant(), Subject: "viewer"}
	read := readerFunc(func(_ context.Context, q ReadQuery) ([]message.Envelope, error) {
		if q.After.ID.String() != "" {
			return []message.Envelope{row(t, "a", "second", initial)}, nil
		}
		return []message.Envelope{row(t, "b", "first", initial), row(t, "a", "second", initial)}, nil
	})
	s := listService(t, authFunc(allow), read, config(func() time.Time { return now }))
	first, err := s.List(t.Context(), actor, Query{Route: route, PageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	token := first.NextCursor
	if len(token) < 2 {
		t.Fatal("missing fixture cursor")
	}
	tampered := "A" + token[1:]
	if tampered == token {
		tampered = "B" + token[1:]
	}
	for _, tc := range []struct {
		name  string
		who   Actor
		query Query
		at    time.Time
	}{
		{"actor", Actor{Tenant: route.Tenant(), Subject: "different"}, Query{Route: route, PageSize: 1, Cursor: token}, initial},
		{"route", actor, Query{Route: scope(t, "tenant", "other"), PageSize: 1, Cursor: token}, initial},
		{"filter", actor, Query{Route: route, PageSize: 1, Cursor: token, Filter: Filter{Through: initial}}, initial},
		{"page size", actor, Query{Route: route, PageSize: 2, Cursor: token}, initial},
		{"tamper", actor, Query{Route: route, PageSize: 1, Cursor: tampered}, initial},
		{"malformed", actor, Query{Route: route, PageSize: 1, Cursor: "not-valid!"}, initial},
		{"short", actor, Query{Route: route, PageSize: 1, Cursor: "YWJj"}, initial},
		{"newline", actor, Query{Route: route, PageSize: 1, Cursor: token + "\n"}, initial},
		{"padding", actor, Query{Route: route, PageSize: 1, Cursor: token + "="}, initial},
		{"overlong", actor, Query{Route: route, PageSize: 1, Cursor: strings.Repeat("A", cursorTokenMax+1)}, initial},
		{"rolled back clock", actor, Query{Route: route, PageSize: 1, Cursor: token}, initial.Add(-time.Nanosecond)},
		{"exact expiry", actor, Query{Route: route, PageSize: 1, Cursor: token}, initial.Add(time.Minute)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now = tc.at
			if p, err := s.List(t.Context(), tc.who, tc.query); !errors.Is(err, ErrInvalid) || p.Messages != nil {
				t.Fatalf("unbound or invalid cursor accepted: %+v %v", p, err)
			}
		})
	}
	now = initial.Add(time.Minute - time.Nanosecond)
	if page, err := s.List(t.Context(), actor, Query{Route: route, PageSize: 1, Cursor: token}); err != nil ||
		!slices.Equal(ids(page), []string{"a"}) {
		t.Fatalf("cursor rejected before exclusive expiry: %+v %v", page, err)
	}

	other := config(func() time.Time { return initial })
	other.CursorKey[0] ^= 1
	if _, err := listService(t, authFunc(allow), read, other).
		List(t.Context(), actor, Query{Route: route, PageSize: 1, Cursor: token}); !errors.Is(err, ErrInvalid) {
		t.Fatal("rotated key accepted an old token")
	}
}

func TestReaderBoundsAndOrderingFailClosed(t *testing.T) {
	now := sampleTime()
	route := scope(t, "tenant", "general")
	a := Actor{Tenant: route.Tenant(), Subject: "viewer"}
	before := now.Add(-time.Second)
	z := row(t, "z", "z", before)
	small := row(t, "a", "a", before)
	for _, tc := range []struct {
		name string
		rows []message.Envelope
	}{
		{"too many", []message.Envelope{z, small, row(t, "later", "x", before.Add(-time.Nanosecond))}},
		{"wrong tie ordering", []message.Envelope{small, z}},
		{"duplicate id at different time", []message.Envelope{z, row(t, "z", "changed", before.Add(-time.Nanosecond))}},
		{"future row outside window", []message.Envelope{row(t, "later", "x", now.Add(time.Nanosecond))}},
		{"old row outside window", []message.Envelope{row(t, "old", "x", before.Add(-time.Nanosecond))}},
		{"zero envelope", []message.Envelope{{}}},
		{"invalid body UTF8", []message.Envelope{row(t, "b", "\xff", before)}},
		{"body too large", []message.Envelope{row(t, "b", strings.Repeat("x", maxBodyBytes+1), before)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := listService(t, authFunc(allow), readerFunc(func(context.Context, ReadQuery) ([]message.Envelope, error) {
				return tc.rows, nil
			}), config(func() time.Time { return now }))
			got, err := s.List(t.Context(), a, Query{Route: route, PageSize: 1, Filter: Filter{From: before}})
			if !errors.Is(err, ErrUnavailable) || got.Messages != nil || got.NextCursor != "" {
				t.Fatalf("bad reader output escaped: %+v %v", got, err)
			}
		})
	}
}

func TestConcurrentCursorsAndLocalSealLimit(t *testing.T) {
	now := sampleTime()
	route := scope(t, "tenant", "general")
	a := Actor{Tenant: route.Tenant(), Subject: "viewer"}
	records := []message.Envelope{row(t, "b", "first", now), row(t, "a", "second", now)}
	var attempts atomic.Int64
	s := listService(t, authFunc(allow), readerFunc(func(_ context.Context, q ReadQuery) ([]message.Envelope, error) {
		attempts.Add(1)
		if q.After.ID.String() == "" {
			return records, nil
		}
		return records[1:], nil
	}), config(func() time.Time { return now }))
	const workers = 12
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			first, err := s.List(t.Context(), a, Query{Route: route, PageSize: 1})
			if err != nil || first.NextCursor == "" {
				t.Errorf("concurrent first page: %v", err)
				return
			}
			last, err := s.List(t.Context(), a, Query{Route: route, PageSize: 1, Cursor: first.NextCursor})
			if err != nil || last.NextCursor != "" || !slices.Equal(ids(last), []string{"a"}) {
				t.Errorf("concurrent continuation: %v", err)
			}
		})
	}
	wg.Wait()
	if attempts.Load() != 2*workers {
		t.Fatalf("missing concurrent reader calls: %d", attempts.Load())
	}
	s.cursor.used.Store(maxLocalTokens)
	if result, err := s.List(t.Context(), a, Query{Route: route, PageSize: 1}); !errors.Is(err, ErrUnavailable) ||
		result.Messages != nil {
		t.Fatal("nonce guard returned an unpageable partial result")
	}
}

func TestLimitsTimeoutAndEmptyWindow(t *testing.T) {
	now := sampleTime()
	route := scope(t, "tenant", "general")
	actor := Actor{Tenant: route.Tenant(), Subject: "viewer"}
	noRead := readerFunc(func(context.Context, ReadQuery) ([]message.Envelope, error) {
		t.Error("invalid or empty request reached reader")
		return nil, nil
	})
	s := listService(t, authFunc(allow), noRead, config(func() time.Time { return now }))
	for _, q := range []Query{
		{Route: route, PageSize: 11},
		{Route: route, Filter: Filter{From: now.Add(time.Second), Through: now}},
		{Route: route, Filter: Filter{Through: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}},
	} {
		if _, err := s.List(t.Context(), actor, q); !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid limit/filter returned %v", err)
		}
	}
	if page, err := s.List(t.Context(), actor, Query{Route: route, Filter: Filter{From: now.Add(time.Second)}}); err != nil ||
		page.Messages == nil || len(page.Messages) != 0 || page.NextCursor != "" {
		t.Fatalf("future-only authorized window = %+v %v", page, err)
	}
	cfg := config(func() time.Time { return now })
	cfg.Timeout = 10 * time.Millisecond
	late := listService(t, authFunc(allow), readerFunc(func(ctx context.Context, _ ReadQuery) ([]message.Envelope, error) {
		<-ctx.Done()
		return nil, nil
	}), cfg)
	if _, err := late.List(t.Context(), actor, Query{Route: route}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("late reader result = %v", err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.List(canceled, actor, Query{Route: route}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("already canceled history result = %v", err)
	}
	cfg.CursorKey = make([]byte, 32)
	if s, err := New(authFunc(allow), noRead, cfg); s != nil || !errors.Is(err, ErrUnavailable) {
		t.Fatal("known all-zero key was accepted")
	}
}

func TestCursorExpiresDuringRead(t *testing.T) {
	initial := sampleTime()
	now := initial
	route := scope(t, "tenant", "general")
	viewer := Actor{Tenant: route.Tenant(), Subject: "viewer"}
	rows := []message.Envelope{row(t, "b", "one", initial), row(t, "a", "two", initial)}
	s := listService(t, authFunc(allow), readerFunc(func(_ context.Context, query ReadQuery) ([]message.Envelope, error) {
		if query.After.ID.String() == "" {
			return rows, nil
		}
		now = initial.Add(time.Minute)
		return rows[1:], nil
	}), config(func() time.Time { return now }))
	first, err := s.List(t.Context(), viewer, Query{Route: route, PageSize: 1})
	if err != nil || first.NextCursor == "" {
		t.Fatalf("could not issue fixture cursor: %v", err)
	}
	now = initial.Add(time.Minute - time.Nanosecond)
	if page, err := s.List(t.Context(), viewer, Query{Route: route, PageSize: 1, Cursor: first.NextCursor}); !errors.Is(err, ErrInvalid) ||
		page.Messages != nil || page.NextCursor != "" {
		t.Fatalf("expired in-flight result was disclosed: %+v %v", page, err)
	}
}
