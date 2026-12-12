package authorization

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

type versionedAuthorityFunc func(context.Context, AdmissionActor, channel.WorldChannelKey) (AdmissionSnapshot, error)

func (f versionedAuthorityFunc) ResolveAdmission(ctx context.Context, a AdmissionActor, r channel.WorldChannelKey) (AdmissionSnapshot, error) {
	return f(ctx, a, r)
}

func admissionFixture(t *testing.T) (AdmissionActor, channel.WorldChannelKey, AdmissionSnapshot) {
	t.Helper()
	tenant, e1 := channel.ParseTenantID("tenant-a")
	world, e2 := channel.ParseWorldID("world-a")
	room, e3 := channel.ParseChannelID("opaque-room")
	player, e4 := channel.ParseGuildPlayerID("canonical-player")
	key, e5 := channel.NewWorldChannelKey(tenant, world, room)
	if err := errors.Join(e1, e2, e3, e4, e5); err != nil {
		t.Fatal(err)
	}
	guild, ok := channel.NewGuildDefinition(key, 4)
	if !ok {
		t.Fatal("invalid definition fixture")
	}
	actor := AdmissionActor{tenant, "account-not-player"}
	return actor, key, AdmissionSnapshot{
		Actor: actor, Player: player, PlayerWorld: world, Route: key,
		Kind: AdmissionGuild, DefinitionRevision: 4,
		Policy: Policy{Allowed: []Action{Subscribe, Publish, History}}, Guild: guild, MembershipRevision: 9,
		Membership: channel.GuildMembership{Route: key, Player: player, DefinitionRevision: 4, MembershipRevision: 9, Present: true},
	}
}

func TestVersionedAdmissionChecksOneCoherentObservation(t *testing.T) {
	actor, key, fixture := admissionFixture(t)
	otherWorld, e1 := channel.ParseWorldID("world-b")
	otherTenant, e2 := channel.ParseTenantID("tenant-b")
	sameAliasOtherTenant, e3 := channel.NewWorldChannelKey(otherTenant, key.World(), key.Channel())
	otherPlayer, e4 := channel.ParseGuildPlayerID("other-player")
	if err := errors.Join(e1, e2, e3, e4); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		edit func(*AdmissionSnapshot)
		want error
	}{
		{"exact-guild", func(*AdmissionSnapshot) {}, nil},
		{"zero-kind", func(s *AdmissionSnapshot) { s.Kind = 0 }, ErrDenied},
		{"unknown-kind", func(s *AdmissionSnapshot) { s.Kind = 255 }, ErrDenied},
		{"no-legacy-fallback-with-guild-evidence", func(s *AdmissionSnapshot) { s.Kind = AdmissionLegacy }, ErrDenied},
		{"wrong-account", func(s *AdmissionSnapshot) { s.Actor.Account = "other-account" }, ErrDenied},
		{"wrong-tenant", func(s *AdmissionSnapshot) { s.Actor.Tenant = otherTenant }, ErrDenied},
		{"foreign-identical-alias", func(s *AdmissionSnapshot) { s.Route = sameAliasOtherTenant }, ErrDenied},
		{"wrong-world-binding", func(s *AdmissionSnapshot) { s.PlayerWorld = otherWorld }, ErrDenied},
		{"wrong-player", func(s *AdmissionSnapshot) { s.Player = otherPlayer }, ErrDenied},
		{"missing-player", func(s *AdmissionSnapshot) { s.Player = channel.GuildPlayerID{} }, ErrDenied},
		{"no-definition-revision", func(s *AdmissionSnapshot) { s.DefinitionRevision = 0 }, ErrDenied},
		{"definition-revision-mismatch", func(s *AdmissionSnapshot) { s.DefinitionRevision++ }, ErrDenied},
		{"membership-fence-newer-than-observation", func(s *AdmissionSnapshot) { s.MembershipRevision++ }, ErrDenied},
		{"post-removal-despite-legacy-member-bit", func(s *AdmissionSnapshot) { s.Membership.Present = false; s.Member = true }, ErrDenied},
		{"membership-is-not-a-grant", func(s *AdmissionSnapshot) { s.Policy = Policy{} }, ErrDenied},
		{"malformed-policy", func(s *AdmissionSnapshot) { s.Policy.Allowed = []Action{Subscribe, Subscribe} }, ErrUnavailable},
		{"explicit-legacy-keeps-membership-policy", func(s *AdmissionSnapshot) {
			s.Kind = AdmissionLegacy
			s.Guild = channel.GuildDefinition{}
			s.Membership = channel.GuildMembership{}
			s.MembershipRevision = 0
			s.Policy.RequiresMembership = []Action{Subscribe}
		}, ErrDenied},
		{"explicit-legacy-positive", func(s *AdmissionSnapshot) {
			s.Kind = AdmissionLegacy
			s.Guild = channel.GuildDefinition{}
			s.Membership = channel.GuildMembership{}
			s.MembershipRevision = 0
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			facts := fixture
			tc.edit(&facts)
			calls := 0
			g, err := NewAdmissionGate(versionedAuthorityFunc(func(ctx context.Context, a AdmissionActor, r channel.WorldChannelKey) (AdmissionSnapshot, error) {
				calls++
				if _, ok := ctx.Deadline(); !ok || a != actor || r != key {
					t.Errorf("resolver received wrong binding or no deadline: %#v %#v", a, r)
				}
				return facts, nil
			}), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if got := g.Check(t.Context(), actor, key, Subscribe); got != tc.want || calls != 1 {
				t.Fatalf("got %v, calls %d; want %v once", got, calls, tc.want)
			}
		})
	}
}

func TestVersionedAdmissionActionAndTimeoutBoundaries(t *testing.T) {
	actor, key, facts := admissionFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var sourceErr error
	cancelDuringRead := false
	calls := 0
	g, err := NewAdmissionGate(versionedAuthorityFunc(func(_ context.Context, _ AdmissionActor, _ channel.WorldChannelKey) (AdmissionSnapshot, error) {
		calls++
		if cancelDuringRead {
			cancel()
		}
		return facts, sourceErr
	}), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Check(ctx, actor, key, Report); err != ErrDenied || calls != 0 {
		t.Fatalf("out of scope action: %v calls %d", err, calls)
	}
	for _, act := range []Action{Subscribe, Publish, History} {
		if err := g.Check(ctx, actor, key, act); err != nil {
			t.Fatalf("action %d: %v", act, err)
		}
	}
	if err := g.CheckRecovery(ctx, actor, key); err != nil {
		t.Fatalf("recovery with Subscribe: %v", err)
	}
	facts.Policy.Allowed = []Action{Publish, History}
	if err := g.CheckRecovery(ctx, actor, key); err != ErrDenied {
		t.Fatalf("recovery without Subscribe: %v", err)
	}
	facts.Policy.Allowed = []Action{Subscribe}
	sourceErr = fmt.Errorf("opaque resolver detail: %w", ErrDenied)
	if err := g.Check(ctx, actor, key, Subscribe); err != ErrDenied {
		t.Fatalf("source denial: %v", err)
	}
	sourceErr = errors.New("opaque storage error")
	if err := g.Check(ctx, actor, key, Subscribe); err != ErrUnavailable {
		t.Fatalf("source unavailable: %v", err)
	}
	sourceErr = nil
	cancelDuringRead = true
	if err := g.Check(ctx, actor, key, Subscribe); err != ErrUnavailable {
		t.Fatalf("late positive result: %v", err)
	}
	callsAfterCancel := calls
	if err := g.Check(ctx, actor, key, Subscribe); err != ErrUnavailable || calls != callsAfterCancel {
		t.Fatalf("canceled request called resolver: %v calls %d", err, calls)
	}
	past, cancelPast := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancelPast()
	if err := g.Check(past, actor, key, Subscribe); err != ErrUnavailable || calls != callsAfterCancel {
		t.Fatalf("expired request called resolver: %v calls %d", err, calls)
	}
}

func TestGuildRecoveryRequiresCurrentMembershipAndSubscribeGrant(t *testing.T) {
	actor, route, facts := admissionFixture(t)
	otherTenant, err := channel.ParseTenantID("foreign-tenant")
	if err != nil {
		t.Fatal(err)
	}
	foreignAlias, err := channel.NewWorldChannelKey(otherTenant, route.World(), route.Channel())
	if err != nil {
		t.Fatal(err)
	}
	lookups := 0
	gate, err := NewAdmissionGate(versionedAuthorityFunc(func(ctx context.Context, a AdmissionActor, key channel.WorldChannelKey) (AdmissionSnapshot, error) {
		lookups++
		if _, bounded := ctx.Deadline(); !bounded || a != actor || key != route {
			t.Error("recovery authority received wrong binding or no deadline")
			return AdmissionSnapshot{}, ErrDenied
		}
		return facts, nil
	}), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	check := func(t *testing.T, key channel.WorldChannelKey, want error, wantLookups int) {
		t.Helper()
		before := lookups
		if got := gate.CheckRecovery(t.Context(), actor, key); got != want || lookups-before != wantLookups {
			t.Fatalf("recovery decision = %v with %d lookups, want %v with %d lookups", got, lookups-before, want, wantLookups)
		}
	}
	original := facts
	original.Policy = Policy{Allowed: []Action{Subscribe}}
	stale := original
	stale.MembershipRevision++
	fresh := stale
	fresh.Membership.MembershipRevision = fresh.MembershipRevision
	freshWithoutGrant := fresh
	freshWithoutGrant.Policy = Policy{Allowed: []Action{Publish, History}}

	// This exercises the domain policy only; no transport recovery is enabled.
	// 这里只验证领域策略，不启用传输层恢复。
	for _, tc := range []struct {
		name        string
		key         channel.WorldChannelKey
		observation AdmissionSnapshot
		want        error
		lookups     int
	}{
		{"current grant and membership permit", route, original, nil, 1},
		{"foreign identical alias is denied before authority", foreignAlias, original, ErrDenied, 0},
		{"old positive membership no longer permits", route, stale, ErrDenied, 1},
		{"fresh exact membership without subscribe grant is denied", route, freshWithoutGrant, ErrDenied, 1},
		{"fresh exact membership and subscribe grant permit", route, fresh, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			facts = tc.observation
			check(t, tc.key, tc.want, tc.lookups)
		})
	}
}
