package memory

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/service/membership"
)

type membershipRow struct {
	revision uint64
	present  bool
}

// The fixture's single lock owns the only authority and membership revisions.
// 此测试夹具用同一把锁管理唯一的权限代次和成员版本。
type membershipFixture struct {
	mu           sync.Mutex
	grant        membership.ServerBinding
	route        channel.WorldChannelKey
	revision     uint64
	rows         map[string]membershipRow
	beforeCommit func(context.Context) error
}

func (f *membershipFixture) ApplyMembership(ctx context.Context, actor membership.ServerBinding, d membership.Delta, next uint64) error {
	if f.beforeCommit != nil {
		if err := f.beforeCommit(ctx); err != nil {
			return err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if actor != f.grant || d.Route != f.route {
		return membership.ErrDenied
	}
	if d.Expected != f.revision {
		return membership.ErrStale
	}
	if next != f.revision+1 {
		return membership.ErrUnconfirmed
	}
	additions := 0
	for _, v := range d.Changes {
		if _, exists := f.rows[v.PlayerID]; !exists {
			additions++
		}
	}
	if len(f.rows)+additions > 64 {
		return membership.ErrUnconfirmed
	}
	for _, v := range d.Changes {
		f.rows[v.PlayerID] = membershipRow{next, v.Present}
	}
	f.revision = next
	return nil
}

func newMembershipFixture(t *testing.T) *membershipFixture {
	t.Helper()
	tenant, e1 := channel.ParseTenantID("tenant")
	world, e2 := channel.ParseWorldID("world")
	id, e3 := channel.ParseChannelID("party")
	route, e4 := channel.NewWorldChannelKey(tenant, world, id)
	if err := errors.Join(e1, e2, e3, e4); err != nil {
		t.Fatal(err)
	}
	return &membershipFixture{grant: membership.ServerBinding{ServerID: "server", Tenant: tenant, World: world, Generation: 1},
		route: route, rows: make(map[string]membershipRow)}
}
func (f *membershipFixture) delta(expected uint64, player string, present bool) membership.Delta {
	return membership.Delta{Route: f.route, Expected: expected,
		Changes: []membership.Change{{Route: f.route, PlayerID: player, Present: present}}}
}
func membershipService(t *testing.T, f *membershipFixture) *membership.Service {
	t.Helper()
	s, err := membership.New(f, 2, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func (f *membershipFixture) revoke() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.grant.Generation++
}

func TestMembershipCompetingDeltasAndRetainedTombstone(t *testing.T) {
	f := newMembershipFixture(t)
	actor := f.grant
	enter, goAhead := make(chan struct{}, 2), make(chan struct{})
	f.beforeCommit = func(ctx context.Context) error {
		select {
		case enter <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-goAhead:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	s := membershipService(t, f)
	type result struct {
		player   string
		revision uint64
		err      error
	}
	results := make(chan result, 2)
	for _, player := range []string{"alpha", "beta"} {
		go func() { v, e := s.Apply(ctx, actor, f.delta(0, player, true)); results <- result{player, v, e} }()
	}
	for range 2 {
		select {
		case <-enter:
		case <-ctx.Done():
			t.Fatal("both operations did not reach transaction boundary")
		}
	}
	close(goAhead)
	winner := ""
	for range 2 {
		select {
		case r := <-results:
			switch {
			case r.err == nil && r.revision == 1 && winner == "":
				winner = r.player
			case r.err == membership.ErrStale && r.revision == 0:
			default:
				t.Fatalf("unexpected result: %+v", r)
			}
		case <-ctx.Done():
			t.Fatal("competing commit did not finish")
		}
	}
	if winner == "" || f.revision != 1 || len(f.rows) != 1 || f.rows[winner] != (membershipRow{1, true}) {
		t.Fatal("did not observe exactly one atomic commit")
	}
	f.beforeCommit = nil
	if v, e := s.Apply(ctx, actor, f.delta(1, winner, false)); v != 2 || e != nil || f.rows[winner] != (membershipRow{2, false}) {
		t.Fatalf("expected a retained rev-2 tombstone: %d %v", v, e)
	}
	if _, e := s.Apply(ctx, actor, f.delta(0, winner, true)); e != membership.ErrStale || f.rows[winner] != (membershipRow{2, false}) {
		t.Fatal("old delta resurrected removed membership")
	}
}

func TestMembershipRevocationBeforeCommitDoesNotWrite(t *testing.T) {
	f := newMembershipFixture(t)
	actor := f.grant
	reached, resume := make(chan struct{}), make(chan struct{})
	f.beforeCommit = func(ctx context.Context) error {
		close(reached)
		select {
		case <-resume:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s := membershipService(t, f)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := s.Apply(ctx, actor, f.delta(0, "player", true)); result <- err }()
	select {
	case <-reached:
	case <-ctx.Done():
		t.Fatal("operation did not reach transaction boundary")
	}
	f.revoke()
	close(resume)
	select {
	case err := <-result:
		if err != membership.ErrDenied || f.revision != 0 || len(f.rows) != 0 {
			t.Fatalf("revoked operation wrote membership: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("revoked operation did not finish")
	}
}
