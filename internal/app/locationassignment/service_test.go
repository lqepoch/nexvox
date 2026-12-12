package locationassignment

import (
	"context"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func setup(t *testing.T) (Config, Writer, Writer, Player, *time.Time) {
	t.Helper()
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	scope, _ := channel.NewWorldScope(tenant, world)
	build := func(k channel.ChannelKind, alias string) channel.RoutingKey {
		id, _ := channel.ParseChannelID(alias)
		key, _ := channel.NewRoutingKey(k, scope, id)
		return key
	}
	character, _ := message.ParseID("character")
	now := time.Unix(1234, 0).UTC()
	cfg := Config{Scope: scope, Account: "account", Character: character,
		Map:         Authority{"map-owner", 1, []channel.RoutingKey{build(channel.KindMap, "same"), build(channel.KindMap, "next")}},
		Proximity:   Authority{"near-owner", 2, []channel.RoutingKey{build(channel.KindProximity, "same")}},
		MaxReceipts: 4, Timeout: time.Second, Now: func() time.Time { return now },
	}
	m := Writer{channel.KindMap, cfg.Map.ServerID, scope, cfg.Map.Epoch, now.Add(time.Minute)}
	p := Writer{channel.KindProximity, cfg.Proximity.ServerID, scope, cfg.Proximity.Epoch, now.Add(time.Minute)}
	return cfg, m, p, Player{scope, cfg.Account, now.Add(time.Minute)}, &now
}

func TestIndependentMoveClearAndReceipts(t *testing.T) {
	cfg, m, p, player, _ := setup(t)
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	a, b, x := cfg.Map.Destinations[0], cfg.Map.Destinations[1], cfg.Proximity.Destinations[0]
	cfg.Map.Destinations[0] = x
	cmd, _ := message.ParseID("shared-command")
	moveID, _ := message.ParseID("move")
	clearID, _ := message.ParseID("clear")
	mapA := Delta{channel.KindMap, cfg.Character, cmd, 0, a}
	nearX := Delta{channel.KindProximity, cfg.Character, cmd, 0, x}
	move := Delta{channel.KindMap, cfg.Character, moveID, 1, b}
	clear := Delta{channel.KindProximity, cfg.Character, clearID, 1, channel.RoutingKey{}}
	grant := func(key channel.RoutingKey, want error) {
		t.Helper()
		if err := s.AuthorizeSubscribe(ctx, player, key); err != want {
			t.Fatalf("fresh grant got %v want %v", err, want)
		}
	}
	apply := func(w Writer, delta Delta, want uint64, werr error) {
		t.Helper()
		if rev, err := s.Apply(ctx, w, delta); rev != want || err != werr {
			t.Fatalf("apply got (%d, %v), want (%d, %v)", rev, err, want, werr)
		}
	}
	grant(a, ErrDenied)
	grant(x, ErrDenied)
	apply(m, nearX, 0, ErrDenied)
	apply(p, mapA, 0, ErrDenied)
	apply(m, mapA, 1, nil)
	grant(a, nil)
	grant(x, ErrDenied)
	apply(p, nearX, 1, nil)
	grant(x, nil)
	changed := mapA
	changed.Destination = b
	apply(m, changed, 0, ErrConflict)
	apply(m, move, 2, nil)
	grant(a, ErrDenied)
	grant(b, nil)
	grant(x, nil)
	apply(m, mapA, 1, nil)
	grant(a, ErrDenied)
	grant(b, nil)
	apply(p, clear, 2, nil)
	apply(p, nearX, 1, nil)
	grant(x, ErrDenied)
	grant(b, nil)
	stale := move
	stale.CommandID, _ = message.ParseID("fresh-stale")
	stale.Destination = a
	apply(m, stale, 0, ErrConflict)
	grant(a, ErrDenied)
}

func TestAssignmentScopeFreshnessAndCaps(t *testing.T) {
	cfg, m, p, player, now := setup(t)
	cfg.MaxReceipts = 1
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	tID, _ := channel.ParseTenantID("outside")
	wID, _ := channel.ParseWorldID("world")
	foreign, _ := channel.NewWorldScope(tID, wID)
	wID, _ = channel.ParseWorldID("outside")
	otherWorld, _ := channel.NewWorldScope(cfg.Scope.Tenant(), wID)
	key := cfg.Map.Destinations[0]
	command, _ := message.ParseID("set")
	change := Delta{channel.KindMap, cfg.Character, command, 0, key}
	if rev, err := s.Apply(ctx, m, change); rev != 1 || err != nil {
		t.Fatalf("initial assignment: %d %v", rev, err)
	}
	for _, scope := range []channel.ChannelScope{foreign, otherWorld} {
		actor := player
		actor.Scope = scope
		other, _ := channel.NewRoutingKey(channel.KindMap, scope, key.ID())
		if s.AuthorizeSubscribe(ctx, actor, key) != ErrDenied || s.AuthorizeSubscribe(ctx, player, other) != ErrDenied {
			t.Fatal("same-name foreign route or viewer received grant")
		}
	}
	for _, w := range []Writer{
		{m.Kind, m.ServerID, foreign, m.Epoch, m.ExpiresAt},
		{m.Kind, m.ServerID, otherWorld, m.Epoch, m.ExpiresAt},
		{m.Kind, m.ServerID, m.Scope, m.Epoch + 1, m.ExpiresAt},
		{m.Kind, m.ServerID, m.Scope, m.Epoch, *now},
		{m.Kind, p.ServerID, m.Scope, m.Epoch, m.ExpiresAt},
	} {
		if rev, err := s.Apply(ctx, w, change); rev != 0 || err != ErrDenied {
			t.Fatalf("noncurrent writer observed receipt: %d %v", rev, err)
		}
	}
	invalid := change
	invalid.Character, _ = message.ParseID("other-character")
	if _, err := s.Apply(ctx, m, invalid); err != ErrDenied {
		t.Fatalf("wrong character: %v", err)
	}
	invalid = change
	invalid.Destination = cfg.Proximity.Destinations[0]
	if _, err := s.Apply(ctx, m, invalid); err != ErrDenied {
		t.Fatalf("other kind: %v", err)
	}
	clear := change
	clear.CommandID, _ = message.ParseID("clear")
	clear.ExpectedRevision, clear.Destination = 1, channel.RoutingKey{}
	if _, err := s.Apply(ctx, m, clear); err != ErrUnavailable {
		t.Fatalf("capacity: %v", err)
	}
	if s.AuthorizeSubscribe(ctx, player, key) != nil {
		t.Fatal("failed clear mutated state")
	}
	if rev, err := s.Apply(ctx, m, change); rev != 1 || err != nil {
		t.Fatalf("receipt lost on capacity: %d %v", rev, err)
	}
	dead, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancel()
	if _, err := s.Apply(dead, m, change); err != ErrUnavailable || s.AuthorizeSubscribe(dead, player, key) != ErrUnavailable {
		t.Fatal("late admission or replay permitted")
	}
	*now = player.ExpiresAt
	if s.AuthorizeSubscribe(ctx, player, key) != ErrDenied {
		t.Fatal("expiry admitted")
	}
	*now = now.Add(-time.Nanosecond)
	if s.AuthorizeSubscribe(ctx, player, key) != ErrUnavailable {
		t.Fatal("backward clock resurrected player")
	}
}

func TestConcurrentMovesWithEqualExpectedRevisionCommitOnce(t *testing.T) {
	cfg, writer, _, player, _ := setup(t)
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	a, b := cfg.Map.Destinations[0], cfg.Map.Destinations[1]
	idA, _ := message.ParseID("move-a")
	idB, _ := message.ParseID("move-b")
	type result struct {
		key channel.RoutingKey
		rev uint64
		err error
	}
	ready := make(chan struct{})
	results := make(chan result, 2)
	ctx := t.Context()
	for _, in := range []Delta{
		{channel.KindMap, cfg.Character, idA, 0, a},
		{channel.KindMap, cfg.Character, idB, 0, b},
	} {
		go func() {
			<-ready
			rev, err := s.Apply(ctx, writer, in)
			results <- result{in.Destination, rev, err}
		}()
	}
	close(ready)
	first, second := <-results, <-results
	if first.err != nil {
		first, second = second, first
	}
	if first.rev != 1 || first.err != nil || second.rev != 0 || second.err != ErrConflict {
		t.Fatalf("expected exactly one CAS winner: (%d %v) (%d %v)", first.rev, first.err, second.rev, second.err)
	}
	if s.AuthorizeSubscribe(ctx, player, first.key) != nil || s.AuthorizeSubscribe(ctx, player, second.key) != ErrDenied {
		t.Fatal("committed assignment is not the sole current grant")
	}
}

func TestIndependentOptionalAuthorities(t *testing.T) {
	for _, enabled := range []channel.ChannelKind{channel.KindMap, channel.KindProximity} {
		t.Run(map[channel.ChannelKind]string{channel.KindMap: "map-only", channel.KindProximity: "proximity-only"}[enabled], func(t *testing.T) {
			cfg, mapWriter, nearWriter, player, _ := setup(t)
			active, inactive := mapWriter, nearWriter
			activeKey, inactiveKey := cfg.Map.Destinations[0], cfg.Proximity.Destinations[0]
			if enabled == channel.KindProximity {
				active, inactive = inactive, active
				activeKey, inactiveKey = inactiveKey, activeKey
				cfg.Map = Authority{}
			} else {
				cfg.Proximity = Authority{}
			}
			s, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			cmd, _ := message.ParseID("single")
			ctx := t.Context()
			if rev, err := s.Apply(ctx, active, Delta{enabled, cfg.Character, cmd, 0, activeKey}); rev != 1 || err != nil {
				t.Fatalf("configured assignment: %d %v", rev, err)
			}
			if err := s.AuthorizeSubscribe(ctx, player, activeKey); err != nil {
				t.Fatalf("configured subscription: %v", err)
			}
			if s.slot(inactive.Kind) != nil || s.AuthorizeSubscribe(ctx, player, inactiveKey) != ErrDenied {
				t.Fatal("disabled sibling allocated or admitted")
			}
			for _, key := range []channel.RoutingKey{inactiveKey, {}} {
				if rev, err := s.Apply(ctx, inactive, Delta{inactive.Kind, cfg.Character, cmd, 0, key}); rev != 0 || err != ErrDenied {
					t.Fatalf("disabled sibling mutation: %d %v", rev, err)
				}
			}
		})
	}
	cfg, _, _, _, _ := setup(t)
	for _, bad := range []Authority{{ServerID: "partial"}, {Epoch: 1}, {Destinations: []channel.RoutingKey{}}, {ServerID: cfg.Map.ServerID, Epoch: 1, Destinations: cfg.Proximity.Destinations}} {
		cfg.Proximity = bad
		if s, err := New(cfg); s != nil || err != ErrInvalid {
			t.Fatalf("partial/shared authority accepted: %v", err)
		}
	}
	cfg.Map, cfg.Proximity = Authority{}, Authority{}
	if s, err := New(cfg); s != nil || err != ErrInvalid {
		t.Fatalf("missing both authorities accepted: %v", err)
	}
}
