package realtime_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

type guildWireAuthorityFunc func(context.Context, authorization.AdmissionActor, channel.WorldChannelKey) (authorization.AdmissionSnapshot, error)

func (f guildWireAuthorityFunc) ResolveAdmission(ctx context.Context, actor authorization.AdmissionActor, route channel.WorldChannelKey) (authorization.AdmissionSnapshot, error) {
	return f(ctx, actor, route)
}

func TestTypedGuildAdmissionOnFreshRealtimeSubscriptions(t *testing.T) {
	for _, codec := range sessionCodecs() {
		t.Run(codec.subprotocol, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			const tenant, account, token = "guild-fixture-tenant", "fixture-account", "synthetic-guild-wire"
			const definitionRevision, originalMembership = 4, 9
			world, worldTopic := sessionTopic(t, tenant, "public-room")
			guild, guildTopic := sessionTopic(t, tenant, "opaque-first")
			sibling, siblingTopic := sessionTopic(t, tenant, "opaque-second")
			foreign, foreignTopic := sessionTopic(t, "other-fixture-tenant", "opaque-first")
			player, err := channel.ParseGuildPlayerID("fixture-player")
			if err != nil {
				t.Fatal(err)
			}
			actor := authorization.AdmissionActor{Tenant: world.Tenant(), Account: account}
			definitions := make(map[channel.WorldChannelKey]channel.GuildDefinition, 2)
			for _, route := range []channel.WorldChannelKey{guild, sibling} {
				definition, ok := channel.NewGuildDefinition(route, definitionRevision)
				if !ok {
					t.Fatal("invalid typed guild fixture")
				}
				definitions[route] = definition
			}
			type observed struct {
				actor authorization.AdmissionActor
				route channel.WorldChannelKey
			}
			observations := make(chan observed, 8)
			var current atomic.Uint64
			current.Store(originalMembership)
			gate, err := authorization.NewAdmissionGate(guildWireAuthorityFunc(func(ctx context.Context, a authorization.AdmissionActor, key channel.WorldChannelKey) (authorization.AdmissionSnapshot, error) {
				select {
				case observations <- observed{a, key}:
				default:
					t.Error("unexpected duplicate admission lookup")
					return authorization.AdmissionSnapshot{}, authorization.ErrUnavailable
				}
				if _, ok := ctx.Deadline(); !ok || a != actor {
					return authorization.AdmissionSnapshot{}, authorization.ErrDenied
				}
				facts := authorization.AdmissionSnapshot{
					Actor: actor, Player: player, PlayerWorld: world.World(), Route: key,
					Kind: authorization.AdmissionLegacy, DefinitionRevision: definitionRevision,
					Policy: authorization.Policy{Allowed: []authorization.Action{authorization.Subscribe}},
				}
				if key == world {
					return facts, nil
				}
				definition, ok := definitions[key]
				if !ok {
					return authorization.AdmissionSnapshot{}, authorization.ErrDenied
				}
				facts.Kind, facts.Guild = authorization.AdmissionGuild, definition
				facts.MembershipRevision = current.Load()
				facts.Membership = channel.GuildMembership{
					Route: key, Player: player, DefinitionRevision: definitionRevision,
					MembershipRevision: originalMembership, Present: key == guild,
				}
				return facts, nil
			}), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			host, endpoint := startSessionHost(ctx, t, adapter.Config{
				Authenticate: func(_ context.Context, got string) (adapter.Subject, error) {
					if got != token {
						return adapter.Subject{}, authorization.ErrDenied
					}
					return adapter.Subject{TenantID: tenant, UserID: account, ExpiresAt: time.Now().Add(time.Minute)}, nil
				},
				AuthorizeSubscribe: func(ctx context.Context, subject adapter.Subject, key channel.WorldChannelKey) error {
					tid, err := channel.ParseTenantID(subject.TenantID)
					if err != nil {
						return authorization.ErrDenied
					}
					return gate.Check(ctx, authorization.AdmissionActor{Tenant: tid, Account: subject.UserID}, key, authorization.Subscribe)
				},
			})
			assertObservation := func(route channel.WorldChannelKey, called bool) {
				t.Helper()
				if called {
					select {
					case got := <-observations:
						if got != (observed{actor, route}) {
							t.Fatal("unexpected authority actor or exact route")
						}
					default:
						t.Fatal("missing authority observation")
					}
				}
				select {
				case <-observations:
					t.Fatal("unexpected extra authority observation")
				default:
				}
			}
			connect := func() *parityPeer {
				t.Helper()
				p := openParityPeer(ctx, t, endpoint, codec)
				expectSessionConnect(ctx, t, p, token, nil)
				return p
			}
			allow := func(p *parityPeer, id uint32, route channel.WorldChannelKey, topic string) {
				t.Helper()
				expectSessionSubscribe(ctx, t, p, id, topic)
				assertObservation(route, true)
			}
			deny := func(p *parityPeer, id uint32, route channel.WorldChannelKey, topic string, checksAuthority bool) {
				t.Helper()
				p.expectDenied(ctx, t, &protocol.Command{Id: id, Subscribe: &protocol.SubscribeRequest{Channel: topic}})
				assertObservation(route, checksAuthority)
			}
			publish := func(route channel.WorldChannelKey, body string) {
				t.Helper()
				if err := host.Publish(ctx, route, []byte(body)); err != nil {
					t.Fatal(err)
				}
			}

			before := connect()
			allow(before, 2, world, worldTopic)
			allow(before, 3, guild, guildTopic)
			deny(before, 4, sibling, siblingTopic, true)
			deny(before, 5, foreign, foreignTopic, false)
			publish(sibling, `{"marker":"nonmember-before"}`)
			publish(foreign, `{"marker":"foreign-before"}`)
			publish(guild, `{"marker":"current-guild"}`)
			publish(world, `{"marker":"public-before"}`)
			before.expectPublication(ctx, t, guildTopic, []byte(`{"marker":"current-guild"}`))
			before.expectPublication(ctx, t, worldTopic, []byte(`{"marker":"public-before"}`))
			before.closeNormally(ctx, t)

			// Only fresh admission is tested; the prior socket is already closed.
			// 仅验证新订阅准入，旧连接已经主动关闭。
			current.Store(originalMembership + 1)
			fresh := connect()
			allow(fresh, 2, world, worldTopic)
			deny(fresh, 3, guild, guildTopic, true)
			deny(fresh, 4, sibling, siblingTopic, true)
			deny(fresh, 5, foreign, foreignTopic, false)
			publish(guild, `{"marker":"stale-guild"}`)
			publish(sibling, `{"marker":"nonmember-after"}`)
			publish(foreign, `{"marker":"foreign-after"}`)
			publish(world, `{"marker":"public-after"}`)
			fresh.expectPublication(ctx, t, worldTopic, []byte(`{"marker":"public-after"}`))
			fresh.closeNormally(ctx, t)
		})
	}
}
