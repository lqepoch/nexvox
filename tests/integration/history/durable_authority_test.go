package history_test

import (
	"context"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/durablehistory"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

const (
	fixtureMaxSubjects = 8
	fixtureMaxRecords  = 64
	fixtureMaxRead     = 51
)

type recordVisibility struct {
	acceptedAt time.Time
	visible    bool
}

type authorityFixture struct {
	mu      sync.Mutex
	scope   durablehistory.Scope
	allowed map[string]bool
	records map[message.ID]recordVisibility
}

func newAuthorityFixture(scope durablehistory.Scope, subjects map[string]bool, records map[message.ID]recordVisibility) (*authorityFixture, error) {
	if !scope.Route.Valid() || scope.Binding.Epoch == 0 || scope.Binding.Revision != 1 ||
		scope.Retained.From.IsZero() || scope.Retained.Through.IsZero() ||
		scope.Retained.Through.Before(scope.Retained.From) || len(subjects) == 0 ||
		len(subjects) > fixtureMaxSubjects || len(records) > fixtureMaxRecords {
		return nil, history.ErrInvalid
	}
	for subject := range subjects {
		if _, err := message.ParseID(subject); err != nil {
			return nil, history.ErrInvalid
		}
	}
	for id, r := range records {
		if id.String() == "" || r.acceptedAt.IsZero() {
			return nil, history.ErrInvalid
		}
	}
	return &authorityFixture{scope: scope, allowed: maps.Clone(subjects), records: maps.Clone(records)}, nil
}

func (f *authorityFixture) Authorize(ctx context.Context, actor history.Actor, route channel.WorldChannelKey) (durablehistory.Scope, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.current(ctx, actor, route)
}

func (f *authorityFixture) current(ctx context.Context, actor history.Actor, route channel.WorldChannelKey) (durablehistory.Scope, error) {
	if ctx.Err() != nil {
		return durablehistory.Scope{}, history.ErrUnavailable
	}
	if f.scope.Route != route || actor.Tenant != route.Tenant() || !f.allowed[actor.Subject] {
		return durablehistory.Scope{}, history.ErrNotFound
	}
	return f.scope, nil
}

func (f *authorityFixture) Recheck(ctx context.Context, actor history.Actor, prior durablehistory.Scope, ids []durablehistory.Candidate) (durablehistory.Scope, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, err := f.current(ctx, actor, prior.Route)
	if err != nil {
		return durablehistory.Scope{}, err
	}
	if len(ids) > fixtureMaxRead {
		return durablehistory.Scope{}, history.ErrUnavailable
	}
	// One lock covers coverage, revision, audience and every visibility decision.
	// 同一把锁覆盖历史范围、版本、受众和每条记录的可见性判断。
	for _, id := range ids {
		r, ok := f.records[id.ID]
		if !ok || !r.visible || !r.acceptedAt.Equal(id.AcceptedAt) ||
			r.acceptedAt.Before(s.Retained.From) || r.acceptedAt.After(s.Retained.Through) {
			return durablehistory.Scope{}, history.ErrNotFound
		}
	}
	return s, nil
}

var staleFixtureUpdate = errors.New("stale authority fixture update")

type change struct {
	revoke   string
	hide     message.ID
	retained *history.Filter
	epoch    uint32
}

func (f *authorityFixture) replace(expected uint64, c change) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.scope.Binding.Revision != expected || expected == ^uint64(0) {
		return staleFixtureUpdate
	}
	// Validate all changes before committing any of them.
	// 提交前先验证全部改动。
	if c.revoke != "" {
		if _, known := f.allowed[c.revoke]; !known {
			return history.ErrInvalid
		}
	}
	record, exists := f.records[c.hide]
	if c.hide.String() != "" && !exists {
		return history.ErrInvalid
	}
	if c.retained != nil && (c.retained.From.IsZero() || c.retained.Through.IsZero() || c.retained.Through.Before(c.retained.From)) {
		return history.ErrInvalid
	}
	if c.epoch != 0 && c.epoch <= f.scope.Binding.Epoch {
		return history.ErrInvalid
	}
	if c.revoke != "" {
		f.allowed[c.revoke] = false
	}
	if exists {
		record.visible = false
		f.records[c.hide] = record
	}
	if c.retained != nil {
		f.scope.Retained = *c.retained
	}
	if c.epoch != 0 {
		f.scope.Binding.Epoch = c.epoch
	}
	f.scope.Binding.Revision++
	return nil
}

type localHistoryStore struct {
	candidate durablehistory.Candidate
	entered   chan<- struct{}
	resume    <-chan struct{}
}

func (s localHistoryStore) Candidates(context.Context, durablehistory.Scope, history.Filter, history.Anchor, uint32) ([]durablehistory.Candidate, error) {
	return []durablehistory.Candidate{s.candidate}, nil
}
func (s localHistoryStore) Hydrate(ctx context.Context, _ channel.WorldChannelKey, ids []durablehistory.Candidate) ([]message.Envelope, error) {
	if len(ids) != 1 || ids[0] != s.candidate {
		return nil, history.ErrUnavailable
	}
	if s.entered != nil {
		close(s.entered)
		select {
		case <-s.resume:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	e, err := message.NewEnvelope(ids[0].ID, "synthetic history", ids[0].AcceptedAt)
	if err != nil {
		return nil, err
	}
	return []message.Envelope{e}, nil
}

func fixture(t *testing.T) (durablehistory.Request, durablehistory.Scope, durablehistory.Candidate) {
	t.Helper()
	tenant, err := channel.ParseTenantID("tenant")
	if err != nil {
		t.Fatal(err)
	}
	world, err := channel.ParseWorldID("world")
	if err != nil {
		t.Fatal(err)
	}
	name, err := channel.ParseChannelID("shared")
	if err != nil {
		t.Fatal(err)
	}
	route, err := channel.NewWorldChannelKey(tenant, world, name)
	if err != nil {
		t.Fatal(err)
	}
	id, err := message.ParseID("message")
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1700000000, 0)
	window := history.Filter{From: at.Add(-time.Hour), Through: at.Add(time.Minute)}
	req := durablehistory.Request{Actor: history.Actor{Tenant: tenant, Subject: "member"}, Route: route, Window: window, PageSize: 1}
	scope := durablehistory.Scope{Route: route, Binding: durablehistory.Binding{Revision: 1, Epoch: 1}, Retained: window}
	return req, scope, durablehistory.Candidate{ID: id, AcceptedAt: at}
}

func TestLocalAuthorityFixtureFencesActualDurableReader(t *testing.T) {
	for _, name := range []string{"unchanged", "revoke", "hide", "shrink-coverage", "change-epoch", "unknown-record"} {
		t.Run(name, func(t *testing.T) {
			req, scope, candidate := fixture(t)
			records := map[message.ID]recordVisibility{candidate.ID: {candidate.AcceptedAt, true}}
			if name == "unknown-record" {
				clear(records)
			}
			f, err := newAuthorityFixture(scope, map[string]bool{"member": true}, records)
			if err != nil {
				t.Fatal(err)
			}
			enter, resume := make(chan struct{}), make(chan struct{})
			store := localHistoryStore{candidate, enter, resume}
			r, err := durablehistory.New([]channel.WorldChannelKey{req.Route}, f, store, store, func() time.Time { return req.Window.Through })
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			type result struct {
				page durablehistory.Page
				err  error
			}
			done := make(chan result, 1)
			go func() { p, e := r.Read(ctx, req); done <- result{p, e} }()
			select {
			case <-enter:
			case <-ctx.Done():
				t.Fatal("reader did not reach hydration barrier")
			}
			var update change
			want := history.ErrNotFound
			switch name {
			case "unchanged":
				want = nil
			case "unknown-record":
			case "revoke":
				update.revoke = req.Actor.Subject
			case "hide":
				update.hide = candidate.ID
			case "shrink-coverage":
				narrow := scope.Retained
				narrow.From = candidate.AcceptedAt.Add(time.Second)
				update.retained = &narrow
			case "change-epoch":
				update.epoch = 2
				want = history.ErrUnavailable
			}
			if name != "unchanged" && name != "unknown-record" && f.replace(1, update) != nil {
				t.Fatal("fixture change failed")
			}
			close(resume)
			select {
			case got := <-done:
				if got.err != want {
					t.Fatalf("want %v; got %v", want, got.err)
				}
				if want == nil {
					if len(got.page.Messages) != 1 || got.page.Messages[0].ID() != candidate.ID {
						t.Fatal("approved body missing")
					}
				} else if got.page.Messages != nil || got.page.Next.ID.String() != "" || got.page.Binding != (durablehistory.Binding{}) {
					t.Fatal("body or continuation escaped revoked fixture")
				}
			case <-ctx.Done():
				t.Fatal("bounded read did not finish")
			}
		})
	}
}

func TestLocalAuthorityFixtureCASAndBounds(t *testing.T) {
	req, scope, candidate := fixture(t)
	records := map[message.ID]recordVisibility{candidate.ID: {candidate.AcceptedAt, true}}
	allowed := map[string]bool{"member": true}
	f, err := newAuthorityFixture(scope, allowed, records)
	if err != nil {
		t.Fatal(err)
	}
	allowed["member"] = false
	clear(records)
	if _, err = f.Recheck(t.Context(), req.Actor, scope, []durablehistory.Candidate{candidate}); err != nil {
		t.Fatal("fixture trusts caller mutation")
	}
	c := make(chan error, 2)
	for range 2 {
		go func() { c <- f.replace(1, change{epoch: 2}) }()
	}
	a, b := <-c, <-c
	if !((a == nil && b == staleFixtureUpdate) || (b == nil && a == staleFixtureUpdate)) {
		t.Fatal("revision permitted concurrent stale writes")
	}
	s, err := f.Authorize(t.Context(), req.Actor, req.Route)
	if err != nil || s.Binding.Revision != 2 || s.Binding.Epoch != 2 {
		t.Fatal("fixture revision is not monotonic")
	}
	if _, err = f.Recheck(t.Context(), req.Actor, s, make([]durablehistory.Candidate, fixtureMaxRead+1)); err != history.ErrUnavailable {
		t.Fatal("unbounded visibility check")
	}
	foreign := req.Actor
	foreign.Tenant = channel.TenantID{}
	if _, err = f.Authorize(t.Context(), foreign, req.Route); err != history.ErrNotFound {
		t.Fatal("foreign tenant learned about scope")
	}
}
