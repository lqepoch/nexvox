package membership

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

type fixture struct {
	mu        sync.Mutex
	authority ServerBinding
	route     channel.WorldChannelKey
	revision  uint64
	rows      map[string]struct {
		present  bool
		revision uint64
	}
	calls int
}

func (f *fixture) ApplyMembership(ctx context.Context, a ServerBinding, d Delta, next uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if a != f.authority || d.Route != f.route {
		return ErrDenied
	}
	if d.Expected != f.revision {
		return ErrStale
	}
	for _, v := range d.Changes {
		f.rows[v.PlayerID] = struct {
			present  bool
			revision uint64
		}{v.Present, next}
	}
	f.revision = next
	return nil
}

func route(t *testing.T, tenant, world, topic string) channel.WorldChannelKey {
	t.Helper()
	a, e1 := channel.ParseTenantID(tenant)
	b, e2 := channel.ParseWorldID(world)
	c, e3 := channel.ParseChannelID(topic)
	r, e4 := channel.NewWorldChannelKey(a, b, c)
	if err := errors.Join(e1, e2, e3, e4); err != nil {
		t.Fatal(err)
	}
	return r
}
func setup(t *testing.T) (*Service, *fixture, Delta) {
	t.Helper()
	r := route(t, "tenant", "world", "channel")
	f := &fixture{authority: ServerBinding{"server", r.Tenant(), r.World(), 1}, route: r, rows: make(map[string]struct {
		present  bool
		revision uint64
	})}
	s, err := New(f, 2, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return s, f, Delta{Route: r, Changes: []Change{{Route: r, PlayerID: "player", Present: true}}}
}

func TestMalformedAndForeignDeltasNeverReachCommit(t *testing.T) {
	for name, edit := range map[string]func(*Delta, *ServerBinding){
		"mixed-world":   func(d *Delta, _ *ServerBinding) { d.Changes[0].Route = route(t, "tenant", "other", "channel") },
		"mixed-channel": func(d *Delta, _ *ServerBinding) { d.Changes[0].Route = route(t, "tenant", "world", "other") },
		"duplicate-opposition": func(d *Delta, _ *ServerBinding) {
			d.Changes = append(d.Changes, Change{Route: d.Route, PlayerID: "player", Present: false})
		},
		"oversized":      func(d *Delta, _ *ServerBinding) { d.Changes = append(d.Changes, d.Changes[0], d.Changes[0]) },
		"empty":          func(d *Delta, _ *ServerBinding) { d.Changes = nil },
		"overflow":       func(d *Delta, _ *ServerBinding) { d.Expected = math.MaxUint64 },
		"foreign-tenant": func(d *Delta, _ *ServerBinding) { d.Route = route(t, "other", "world", "channel") },
		"foreign-world":  func(d *Delta, _ *ServerBinding) { d.Route = route(t, "tenant", "other", "channel") },
		"no-generation":  func(_ *Delta, a *ServerBinding) { a.Generation = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			s, f, d := setup(t)
			a := f.authority
			edit(&d, &a)
			got, err := s.Apply(t.Context(), a, d)
			want := ErrInvalid
			if name == "foreign-tenant" || name == "foreign-world" || name == "no-generation" {
				want = ErrDenied
			}
			if got != 0 || err != want || f.calls != 0 || len(f.rows) != 0 {
				t.Fatalf("not rejected before commit: %d %v", got, err)
			}
		})
	}
}
func TestVersionAndTombstoneUnderAtomicAuthority(t *testing.T) {
	s, f, d := setup(t)
	actor := f.authority
	d.Changes = append(d.Changes, Change{Route: d.Route, PlayerID: "another", Present: true})
	if rev, err := s.Apply(t.Context(), actor, d); rev != 1 || err != nil {
		t.Fatalf("first delta: %d %v", rev, err)
	}
	// Stale deltas must not touch either player or advance the revision.
	// 过期增量不得变更任一玩家或推进版本。
	d.Changes[0].Present = false
	if _, err := s.Apply(t.Context(), actor, d); err != ErrStale || !f.rows["player"].present || f.revision != 1 {
		t.Fatalf("stale write: %v", err)
	}
	d.Expected = 1
	d.Changes = d.Changes[:1]
	if rev, err := s.Apply(t.Context(), actor, d); rev != 2 || err != nil || f.rows["player"].present || f.rows["player"].revision != 2 {
		t.Fatalf("missing durable-shape tombstone: %d %v", rev, err)
	}
	f.authority.Generation++
	if _, err := s.Apply(t.Context(), actor, d); err != ErrDenied || f.revision != 2 {
		t.Fatalf("conflict exposed to revoked generation: %v", err)
	}
}
