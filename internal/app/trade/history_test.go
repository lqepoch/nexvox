package trade

import (
	"context"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestHistoryRequiresIndependentGrantAndConcealsScope(t *testing.T) {
	f := setup(t)
	publish := func(context.Context, channel.RoutingKey, []byte) error {
		t.Error("history authorization published")
		return nil
	}
	ctx := t.Context()
	off := build(t, f, publish)
	provision(t, off, f, f.key)
	if err := off.AuthorizeSubscribe(ctx, f.player, f.key); err != nil {
		t.Fatal(err)
	}
	if permit, err := off.AuthorizeHistory(ctx, f.player, f.key); permit != (HistoryPermit{}) || err != ErrDenied {
		t.Fatalf("history inherited existing grants: %v", err)
	}
	f.cfg.AllowHistory, f.cfg.AllowSubscribe = true, false
	s := build(t, f, publish)
	provision(t, s, f, f.key)
	if err := s.AuthorizeSubscribe(ctx, f.player, f.key); err != ErrDenied {
		t.Fatalf("history implied subscribe: %v", err)
	}
	foreign := scopeFor(t, "foreign", "w")
	list := []struct {
		name  string
		actor Player
		key   channel.RoutingKey
	}{
		{"missing", f.player, route(t, f.cfg.Scope, channel.KindTrade, "missing")},
		{"world-alias", f.player, route(t, f.cfg.Scope, channel.KindWorld, "general")},
		{"foreign-tenant", f.player, route(t, foreign, channel.KindTrade, "general")},
		{"foreign-world", f.player, route(t, scopeFor(t, "t", "foreign"), channel.KindTrade, "general")},
		{"foreign-actor", Player{foreign, f.player.Subject, f.player.ExpiresAt}, f.key},
		{"manager", Player{f.manager.Scope, f.manager.Subject, f.manager.ExpiresAt}, f.key},
		{"expired", Player{f.player.Scope, f.player.Subject, f.cfg.Now()}, f.key},
	}
	for _, tc := range list {
		t.Run(tc.name, func(t *testing.T) {
			if permit, err := s.AuthorizeHistory(ctx, tc.actor, tc.key); permit != (HistoryPermit{}) || err != ErrDenied {
				t.Fatalf("unexpected history authority: %v", err)
			}
		})
	}
}

func TestHistoryRecheckUsesExactCurrentAuthority(t *testing.T) {
	f := setup(t)
	f.cfg.AllowHistory = true
	publish := func(context.Context, channel.RoutingKey, []byte) error { t.Error("unexpected publication"); return nil }
	s, other := build(t, f, publish), build(t, f, publish)
	second := route(t, f.cfg.Scope, channel.KindTrade, "second")
	provision(t, s, f, f.key)
	provision(t, other, f, f.key)
	provision(t, s, f, second)
	ctx := t.Context()
	permit, err := s.AuthorizeHistory(ctx, f.player, f.key)
	if err != nil || permit.revision != 1 || s.RecheckHistory(ctx, f.player, f.key, permit) != nil {
		t.Fatalf("current Trade history denied: %v", err)
	}
	stale := permit
	stale.revision++
	renewed := f.player
	renewed.ExpiresAt = renewed.ExpiresAt.Add(time.Second)
	for _, err := range []error{
		other.RecheckHistory(ctx, f.player, f.key, permit),
		s.RecheckHistory(ctx, f.player, second, permit),
		s.RecheckHistory(ctx, renewed, f.key, permit),
		s.RecheckHistory(ctx, f.player, f.key, stale),
		s.RecheckHistory(ctx, f.player, f.key, HistoryPermit{}),
	} {
		if err != ErrDenied {
			t.Fatalf("nonmatching permit: %v", err)
		}
	}
	late, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancel()
	if s.RecheckHistory(late, f.player, f.key, permit) != ErrUnavailable {
		t.Fatal("late read release permitted")
	}
	f.now.Store(f.player.ExpiresAt.UnixNano())
	if s.RecheckHistory(ctx, f.player, f.key, permit) != ErrDenied {
		t.Fatal("exact expiry permitted")
	}
	f.now.Add(-1)
	if s.RecheckHistory(ctx, f.player, f.key, permit) != ErrUnavailable {
		t.Fatal("clock rollback revived history authority")
	}
}

func TestTradeArchiveBetweenHistoryChecksConcealsResult(t *testing.T) {
	f := setup(t)
	f.cfg.AllowHistory = true
	s := build(t, f, func(context.Context, channel.RoutingKey, []byte) error { t.Error("unexpected publication"); return nil })
	provision(t, s, f, f.key)
	ctx := t.Context()
	permit, err := s.AuthorizeHistory(ctx, f.player, f.key)
	if err != nil {
		t.Fatal(err)
	}
	archived := make(chan error, 1)
	go func() {
		_, err := s.Archive(ctx, f.manager, f.key, 1)
		archived <- err
	}()
	if err := <-archived; err != nil {
		t.Fatal(err)
	}
	if err := s.RecheckHistory(ctx, f.player, f.key, permit); err != ErrDenied {
		t.Fatalf("pre-archive witness released a result: %v", err)
	}
	if got, err := s.AuthorizeHistory(ctx, f.player, f.key); got != (HistoryPermit{}) || err != ErrDenied {
		t.Fatalf("archived definition disclosed: %v", err)
	}
	if _, err := s.Create(ctx, f.manager, f.key, 0); err != ErrConflict {
		t.Fatalf("archived identity reused: %v", err)
	}
}
