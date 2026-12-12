// Package channelpolicy_test verifies named synthetic channel policy scenarios.
// channelpolicy_test 包验证具名合成频道策略场景。
package channelpolicy_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/service/authorization"
	"github.com/lqepoch/nexvox/internal/service/membership"
	"github.com/lqepoch/nexvox/internal/service/moderation"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

type playerContextKey struct{}
type matrixRow struct {
	server   membership.ServerBinding
	grants   authorization.Policy
	member   bool
	revision uint64
}
type matrixPolicy struct {
	// Sequential fixture owns one explicit player and exactly four opaque routes.
	// 顺序执行的夹具仅持有一个明确玩家与四条不透明路由。
	player string
	tenant channel.TenantID
	rows   map[channel.WorldChannelKey]*matrixRow
}

func (p *matrixPolicy) Resolve(ctx context.Context, key channel.WorldChannelKey) (authorization.Snapshot, error) {
	if ctx.Err() != nil {
		return authorization.Snapshot{}, ctx.Err()
	}
	player, _ := ctx.Value(playerContextKey{}).(string)
	row := p.rows[key]
	if player != p.player || key.Tenant() != p.tenant || row == nil {
		return authorization.Snapshot{}, nil
	}
	return authorization.Snapshot{ActorTenant: p.tenant, Channel: key, Member: row.member, Policy: row.grants}, nil
}
func (p *matrixPolicy) ApplyMembership(ctx context.Context, who membership.ServerBinding, d membership.Delta, next uint64) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	row := p.rows[d.Route]
	if row == nil || who != row.server || len(d.Changes) != 1 || d.Changes[0].PlayerID != p.player {
		return membership.ErrDenied
	}
	if row.revision != d.Expected {
		return membership.ErrStale
	}
	row.member, row.revision = d.Changes[0].Present, next
	return nil
}

func worldRoute(t *testing.T, tenant, room string) channel.WorldChannelKey {
	t.Helper()
	tn, e1 := channel.ParseTenantID(tenant)
	w, e2 := channel.ParseWorldID("fixture-world")
	c, e3 := channel.ParseChannelID(room)
	k, e4 := channel.NewWorldChannelKey(tn, w, c)
	if err := errors.Join(e1, e2, e3, e4); err != nil {
		t.Fatal(err)
	}
	return k
}

type matrixDMPolicy struct {
	store      *memory.PrivateMessageFixture
	moderation *moderation.Service
	actors     map[channel.PrivateParticipant]moderation.Principal
}

func (p matrixDMPolicy) CheckSend(ctx context.Context, scope privatemessage.Scope) (privatemessage.Grant, error) {
	actor, a := p.actors[scope.Actor]
	peer, b := p.actors[scope.Peer]
	if !a || !b {
		return privatemessage.Grant{}, privatemessage.ErrDenied
	}
	decision, err := p.moderation.CheckPrivate(ctx, actor, peer, moderation.Send)
	if err != nil || decision != moderation.Permit {
		return privatemessage.Grant{}, privatemessage.ErrDenied
	}
	return p.store.CheckSend(ctx, scope)
}

type observedDMAppender struct {
	store *memory.PrivateMessageFixture
	calls int
}

func (p *observedDMAppender) AppendPrivate(ctx context.Context, r privatemessage.Record) (privatemessage.Receipt, error) {
	p.calls++
	return p.store.AppendPrivate(ctx, r)
}

func TestSyntheticChannelScenarioMatrix(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	const player = "scenario-player"
	guild := worldRoute(t, "tenant-a", "guild-one")
	otherGuild := worldRoute(t, "tenant-a", "guild-two")
	alliance := worldRoute(t, "tenant-a", "alliance-one")
	trade := worldRoute(t, "tenant-a", "trade-one")
	foreignTrade := worldRoute(t, "tenant-b", "trade-one")
	localActor := context.WithValue(ctx, playerContextKey{}, player)
	shared := authorization.Policy{Allowed: []authorization.Action{authorization.Subscribe}, RequiresMembership: []authorization.Action{authorization.Subscribe}}
	policy := &matrixPolicy{player: player, tenant: guild.Tenant(), rows: map[channel.WorldChannelKey]*matrixRow{
		guild:      {grants: shared, member: true, revision: 1},
		otherGuild: {grants: shared},
		alliance: {grants: shared, member: true, revision: 1, server: membership.ServerBinding{
			ServerID: "fixture-game-server", Tenant: alliance.Tenant(), World: alliance.World(), Generation: 1,
		}},
		trade: {grants: authorization.Policy{Allowed: []authorization.Action{authorization.Publish}}},
	}}
	gate, err := authorization.New(policy, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	check := func(t *testing.T, key channel.WorldChannelKey, action authorization.Action, want error) {
		t.Helper()
		if got := gate.Check(localActor, key, action); got != want {
			t.Fatalf("%s action %d: %v, want %v", key.Channel().String(), action, got, want)
		}
	}

	t.Run("guild membership grants only the exact guild", func(t *testing.T) {
		check(t, guild, authorization.Subscribe, nil)
		check(t, otherGuild, authorization.Subscribe, authorization.ErrDenied)
		check(t, guild, authorization.Publish, authorization.ErrDenied)
	})
	t.Run("alliance remove then stale membership replay denies", func(t *testing.T) {
		check(t, alliance, authorization.Subscribe, nil)
		sync, err := membership.New(policy, 1, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		delta := membership.Delta{Route: alliance, Expected: 1, Changes: []membership.Change{{Route: alliance, PlayerID: player, Present: false}}}
		if v, err := sync.Apply(ctx, policy.rows[alliance].server, delta); v != 2 || err != nil {
			t.Fatalf("actual membership removal: %d %v", v, err)
		}
		// The real membership service propagates the synthetic fixture's revision fence.
		// This is an explicit stale retry, not persistence or automatic retry evidence.
		// 真实成员服务传递合成夹具的版本栅栏；此处显式重试旧版本，不证明持久化或自动重试。
		delta.Changes[0].Present = true
		if v, err := sync.Apply(ctx, policy.rows[alliance].server, delta); v != 0 || err != membership.ErrStale {
			t.Fatalf("stale alliance delta: %d %v", v, err)
		}
		check(t, alliance, authorization.Subscribe, authorization.ErrDenied)
		check(t, guild, authorization.Subscribe, nil)
	})
	t.Run("trade grant is action and tenant scoped", func(t *testing.T) {
		check(t, trade, authorization.Publish, nil)
		check(t, trade, authorization.Subscribe, authorization.ErrDenied)
		check(t, foreignTrade, authorization.Publish, authorization.ErrDenied)
		check(t, alliance, authorization.Publish, authorization.ErrDenied)
	})
	t.Run("private block is bilateral and cannot be bypassed via retry", func(t *testing.T) {
		const remote = "scenario-peer"
		now := time.Unix(1800000000, 0).UTC()
		clock := func() time.Time { return now }
		a, e1 := channel.NewPrivateParticipant(guild.Tenant(), player)
		b, e2 := channel.NewPrivateParticipant(guild.Tenant(), remote)
		pair, e3 := channel.NewPrivatePair(a, b)
		aID, e4 := moderation.ParseSubjectID(player)
		bID, e5 := moderation.ParseSubjectID(remote)
		retry, e6 := message.ParseID("matrix-same-retry")
		if err := errors.Join(e1, e2, e3, e4, e5, e6); err != nil {
			t.Fatal(err)
		}
		ap := moderation.Principal{Tenant: guild.Tenant(), Subject: aID}
		bp := moderation.Principal{Tenant: guild.Tenant(), Subject: bID}
		modRepo, err := memory.NewModerationRepository(2)
		if err != nil {
			t.Fatal(err)
		}
		overlay, err := moderation.New(modRepo, moderation.Config{Timeout: time.Second, MaxMute: time.Minute, Now: clock})
		if err != nil {
			t.Fatal(err)
		}
		store, err := memory.NewPrivateMessageFixture(2, 3, clock)
		if err != nil {
			t.Fatal(err)
		}
		appender := &observedDMAppender{store: store}
		svc, err := privatemessage.New(matrixDMPolicy{store, overlay, map[channel.PrivateParticipant]moderation.Principal{a: ap, b: bp}}, appender, clock, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		forward := privatemessage.Request{Scope: privatemessage.Scope{Actor: a, Peer: b, Pair: pair}, RetryKey: retry, Body: "synthetic fixture"}
		backward := privatemessage.Request{Scope: privatemessage.Scope{Actor: b, Peer: a, Pair: pair}, RetryKey: retry, Body: forward.Body}
		for _, command := range []privatemessage.Request{forward, backward} {
			if rev, err := store.SetRule(ctx, command.Scope, 0, true); rev != 1 || err != nil {
				t.Fatalf("fixture grant: %d %v", rev, err)
			}
		}
		first, err := svc.Send(ctx, forward)
		if err != nil || first.ID.String() == "" {
			t.Fatalf("forward acceptance: %v", err)
		}
		second, err := svc.Send(ctx, backward)
		if err != nil || second.ID.String() == "" || second.ID == first.ID {
			t.Fatalf("reverse acceptance: %v", err)
		}
		change := func(actor, peer moderation.Principal, kind moderation.Change, expected uint64) {
			t.Helper()
			if rev, err := overlay.Apply(ctx, actor, peer, moderation.Mutation{Change: kind, ExpectedRevision: expected}); rev != expected+1 || err != nil {
				t.Fatalf("moderation change: %d %v", rev, err)
			}
		}
		unused, err := message.ParseID("matrix-unused-key")
		if err != nil {
			t.Fatal(err)
		}
		freshForward, freshBackward := forward, backward
		freshForward.RetryKey, freshBackward.RetryKey = unused, unused
		denyBlocked := func() {
			t.Helper()
			for _, command := range []privatemessage.Request{forward, backward, freshForward, freshBackward} {
				if got, err := svc.Send(ctx, command); got != (privatemessage.Receipt{}) || err != privatemessage.ErrDenied {
					t.Fatalf("blocked send obtained any acceptance: %v", err)
				}
			}
			if appender.calls != 2 {
				t.Fatal("blocked sends consulted underlying receipt/append")
			}
		}
		// Sequenced local composition only: this does not prove that the distinct
		// moderation store and private append writer share a commit-time fence.
		// 仅验证有序本地组装，不证明独立审核存储与私信写入共享提交时栅栏。
		change(ap, bp, moderation.Block, 0)
		denyBlocked()
		change(bp, ap, moderation.Unblock, 0)
		denyBlocked()
		check(t, trade, authorization.Publish, nil)
		change(ap, bp, moderation.Unblock, 1)
		for _, want := range []struct {
			command privatemessage.Request
			receipt privatemessage.Receipt
		}{{forward, first}, {backward, second}} {
			if got, err := svc.Send(ctx, want.command); err != nil || got != want.receipt {
				t.Fatalf("owner lift did not permit exact original retry: %v", err)
			}
		}
		// An unused retry key denied under the block was never submitted to the writer.
		// 封锁期间拒绝的未使用重试键从未提交给写入层。
		fresh, err := svc.Send(ctx, freshForward)
		if err != nil || fresh.ID.String() == "" || fresh.ID == first.ID || fresh.ID == second.ID {
			t.Fatalf("formerly denied unused key did not yield a new receipt: %v", err)
		}
		if got, err := svc.Send(ctx, freshForward); err != nil || got != fresh {
			t.Fatalf("newly accepted send did not replay the same receipt: %v", err)
		}
		if appender.calls != 6 {
			t.Fatalf("unexpected total append calls: %d", appender.calls)
		}
	})
}
