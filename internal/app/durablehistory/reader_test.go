package durablehistory

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

type policy struct {
	authorize func(context.Context, history.Actor, channel.WorldChannelKey) (Scope, error)
	recheck   func(context.Context, history.Actor, Scope, []Candidate) (Scope, error)
}

func (p policy) Authorize(c context.Context, a history.Actor, r channel.WorldChannelKey) (Scope, error) {
	return p.authorize(c, a, r)
}
func (p policy) Recheck(c context.Context, a history.Actor, s Scope, ids []Candidate) (Scope, error) {
	return p.recheck(c, a, s, ids)
}

type ptrFunc func(context.Context, Scope, history.Filter, history.Anchor, uint32) ([]Candidate, error)

func (p ptrFunc) Candidates(c context.Context, s Scope, w history.Filter, a history.Anchor, n uint32) ([]Candidate, error) {
	return p(c, s, w, a, n)
}

type bodyFunc func(context.Context, channel.WorldChannelKey, []Candidate) ([]message.Envelope, error)

func (b bodyFunc) Hydrate(c context.Context, r channel.WorldChannelKey, ids []Candidate) ([]message.Envelope, error) {
	return b(c, r, ids)
}

func fixture(t *testing.T) (Request, Scope, []Candidate) {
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
	at := time.Unix(1700000000, 123).UTC()
	window := history.Filter{From: at.Add(-time.Hour), Through: at}
	id := func(v string) message.ID {
		x, err := message.ParseID(v)
		if err != nil {
			t.Fatal(err)
		}
		return x
	}
	return Request{Actor: history.Actor{Tenant: tenant, Subject: "subject"}, Route: route, Window: window, PageSize: 2},
		Scope{Route: route, Binding: Binding{7, 2}, Retained: window},
		[]Candidate{{id("z"), at}, {id("y"), at}, {id("x"), at.Add(-time.Second)}}
}
func envelopes(t *testing.T, records []Candidate) []message.Envelope {
	t.Helper()
	out := make([]message.Envelope, 0, len(records))
	for _, c := range records {
		e, err := message.NewEnvelope(c.ID, "synthetic body", c.AcceptedAt)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, e)
	}
	return out
}

func TestReadSuccessfulPageNeedsFinalFence(t *testing.T) {
	q, scope, rows := fixture(t)
	var steps []string
	check := func(c context.Context) {
		t.Helper()
		if deadline, ok := c.Deadline(); !ok || time.Until(deadline) > readBudget {
			t.Fatal("request not bounded")
		}
	}
	p := policy{
		authorize: func(c context.Context, a history.Actor, r channel.WorldChannelKey) (Scope, error) {
			check(c)
			steps = append(steps, "authorize")
			if a != q.Actor || r != q.Route {
				t.Fatal("actor or route replaced")
			}
			return scope, nil
		},
		recheck: func(c context.Context, a history.Actor, s Scope, ids []Candidate) (Scope, error) {
			check(c)
			steps = append(steps, "fence")
			if a != q.Actor || s != scope || !reflect.DeepEqual(ids, rows) {
				t.Fatal("wrong final scope or visibility inputs")
			}
			return s, nil
		},
	}
	pointers := ptrFunc(func(c context.Context, s Scope, w history.Filter, a history.Anchor, n uint32) ([]Candidate, error) {
		check(c)
		steps = append(steps, "query")
		if s != scope || w != q.Window || a != q.After || n != q.PageSize {
			t.Fatal("pointer input grew or changed")
		}
		return rows, nil
	})
	body := bodyFunc(func(c context.Context, r channel.WorldChannelKey, ids []Candidate) ([]message.Envelope, error) {
		check(c)
		steps = append(steps, "hydrate")
		if r != q.Route || !reflect.DeepEqual(ids, rows) {
			t.Fatal("hydration did not receive checked batch")
		}
		return envelopes(t, ids), nil
	})
	r, err := New([]channel.WorldChannelKey{q.Route}, p, pointers, body, func() time.Time { return q.Window.Through })
	if err != nil {
		t.Fatal(err)
	}
	page, err := r.Read(t.Context(), q)
	if err != nil || len(page.Messages) != 2 || page.Messages[0].ID() != rows[0].ID ||
		page.Next.ID != rows[1].ID || page.Next.AcceptedAt != rows[1].AcceptedAt || page.Binding != scope.Binding ||
		!reflect.DeepEqual(steps, []string{"authorize", "query", "hydrate", "fence"}) {
		t.Fatalf("did not fence proper page before release: steps=%v err=%v", steps, err)
	}
}

func TestReadFailsClosedDuringHydrationAndFinalFence(t *testing.T) {
	for _, name := range []string{"revoked", "hidden-record", "revision", "epoch", "retention", "fence-provider", "cancelled", "wrong-body", "wrong-window", "foreign", "unlisted", "stale-cursor", "duplicate", "bad-order", "empty", "empty-revoked"} {
		t.Run(name, func(t *testing.T) {
			q, scope, rows := fixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var authCalls, ptrCalls, bodyCalls, checks int
			revoked := false
			p := policy{authorize: func(_ context.Context, _ history.Actor, _ channel.WorldChannelKey) (Scope, error) {
				authCalls++
				return scope, nil
			}, recheck: func(_ context.Context, _ history.Actor, s Scope, _ []Candidate) (Scope, error) {
				checks++
				switch name {
				case "revoked":
					if !revoked {
						t.Fatal("revocation test never interrupted hydration")
					}
					return Scope{}, history.ErrNotFound
				case "hidden-record", "empty-revoked":
					return Scope{}, history.ErrDenied
				case "revision":
					s.Binding.Revision++
				case "epoch":
					s.Binding.Epoch++
				case "retention":
					s.Retained.From = s.Retained.From.Add(time.Second)
				case "fence-provider":
					return Scope{}, errors.New("sensitive provider detail")
				}
				return s, nil
			}}
			ptr := ptrFunc(func(context.Context, Scope, history.Filter, history.Anchor, uint32) ([]Candidate, error) {
				ptrCalls++
				switch name {
				case "duplicate":
					return []Candidate{rows[0], rows[0]}, nil
				case "bad-order":
					return []Candidate{rows[1], rows[0]}, nil
				case "empty", "empty-revoked":
					return nil, nil
				case "wrong-window":
					rows[0].AcceptedAt = q.Window.Through.Add(time.Second)
				}
				return rows, nil
			})
			body := bodyFunc(func(_ context.Context, _ channel.WorldChannelKey, records []Candidate) ([]message.Envelope, error) {
				bodyCalls++
				if name == "revoked" {
					revoked = true
				}
				if name == "cancelled" {
					cancel()
				}
				if name == "wrong-body" {
					records[0] = records[1]
				}
				return envelopes(t, records), nil
			})
			allowed := []channel.WorldChannelKey{q.Route}
			if name == "unlisted" {
				other, err := channel.ParseChannelID("private")
				if err != nil {
					t.Fatal(err)
				}
				allowed[0], err = channel.NewWorldChannelKey(q.Route.Tenant(), q.Route.World(), other)
				if err != nil {
					t.Fatal(err)
				}
			}
			if name == "foreign" {
				q.Actor.Tenant = channel.TenantID{}
			}
			if name == "stale-cursor" {
				q.After = history.Anchor{ID: rows[0].ID, AcceptedAt: rows[0].AcceptedAt}
				q.Continuation = Binding{6, 2}
			}
			r, err := New(allowed, p, ptr, body, func() time.Time { return q.Window.Through })
			if err != nil {
				t.Fatal(err)
			}
			got, err := r.Read(ctx, q)
			want := history.ErrUnavailable
			switch name {
			case "unlisted", "foreign":
				want = history.ErrNotFound
				if authCalls+ptrCalls+bodyCalls+checks != 0 {
					t.Fatal("concealed route reached a dependency")
				}
			case "revoked", "hidden-record", "empty-revoked":
				want = history.ErrNotFound
			case "stale-cursor":
				want = history.ErrInvalid
				if authCalls != 1 || ptrCalls != 0 {
					t.Fatal("stale authority reached lookup")
				}
			case "empty":
				if err != nil || len(got.Messages) != 0 || checks != 1 || bodyCalls != 0 {
					t.Fatal("genuinely empty page was not reauthorized")
				}
				return
			}
			if err != want || got.Messages != nil || !got.Next.AcceptedAt.IsZero() || got.Binding != (Binding{}) {
				t.Fatalf("data or cursor released on failure: err=%v", err)
			}
		})
	}
}
