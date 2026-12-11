package channelpolicy_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/service/authorization"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

// These repetitions check a policy oracle, not user count, transport, or throughput.
// 这些重复执行用于检查策略预期，不代表用户数、传输能力或吞吐量。
func TestSyntheticAuthorizationDecisionCensus(t *testing.T) {
	const banks, rounds = 8, 5000
	const (
		permit = iota
		channelDenied
		privateConcealed
		decisionKinds
	)
	type decisionCase struct {
		name string
		want int
		run  func() (int, error)
	}
	var fixtures [banks][10]decisionCase
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	now := time.Unix(1800000000, 0).UTC()
	repo, err := memory.NewModerationRepository(banks)
	if err != nil {
		t.Fatal(err)
	}
	overlay, err := moderation.New(repo, moderation.Config{
		Timeout: time.Second, MaxMute: time.Minute, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	subscribeMember := authorization.Policy{
		Allowed: []authorization.Action{authorization.Subscribe}, RequiresMembership: []authorization.Action{authorization.Subscribe},
	}
	for i := range fixtures {
		tenant := fmt.Sprintf("tenant-%d", i%2)
		suffix := fmt.Sprintf("-%d", i)
		player := "player" + suffix
		guild := worldRoute(t, tenant, "guild"+suffix)
		otherGuild := worldRoute(t, tenant, "other-guild"+suffix)
		alliance := worldRoute(t, tenant, "alliance"+suffix)
		removedAlliance := worldRoute(t, tenant, "alliance-removed"+suffix)
		trade := worldRoute(t, tenant, "trade"+suffix)
		foreignTrade := worldRoute(t, fmt.Sprintf("tenant-%d", 1-i%2), "trade"+suffix)
		authority := &matrixPolicy{tenant: guild.Tenant(), player: player, rows: map[channel.WorldChannelKey]*matrixRow{
			guild:           {grants: subscribeMember, member: true},
			otherGuild:      {grants: subscribeMember},
			alliance:        {grants: subscribeMember, member: true},
			removedAlliance: {grants: subscribeMember},
			trade:           {grants: authorization.Policy{Allowed: []authorization.Action{authorization.Publish}}},
		}}
		gate, err := authorization.New(authority, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		actorCtx := context.WithValue(ctx, playerContextKey{}, player)
		world := func(key channel.WorldChannelKey, action authorization.Action) func() (int, error) {
			return func() (int, error) {
				err := gate.Check(actorCtx, key, action)
				switch {
				case err == nil:
					return permit, nil
				case errors.Is(err, authorization.ErrDenied):
					return channelDenied, nil
				default:
					return -1, err
				}
			}
		}
		principal := func(name string) moderation.Principal {
			id, err := moderation.ParseSubjectID(name)
			if err != nil {
				t.Fatal(err)
			}
			return moderation.Principal{Tenant: guild.Tenant(), Subject: id}
		}
		actor, blockedPeer, clearPeer := principal(player), principal("blocked"+suffix), principal("clear"+suffix)
		if v, err := overlay.Apply(ctx, actor, blockedPeer, moderation.Mutation{Change: moderation.Block}); v != 1 || err != nil {
			t.Fatalf("seed block: revision %d, %v", v, err)
		}
		private := func(actor, peer moderation.Principal) func() (int, error) {
			return func() (int, error) {
				decision, err := overlay.CheckPrivate(ctx, actor, peer, moderation.Send)
				if err != nil {
					return -1, err
				}
				switch decision {
				case moderation.Permit:
					return permit, nil
				case moderation.Conceal:
					return privateConcealed, nil
				default:
					return -1, nil
				}
			}
		}
		fixtures[i] = [10]decisionCase{
			{"guild-exact-subscribe", permit, world(guild, authorization.Subscribe)},
			{"guild-other-subscribe", channelDenied, world(otherGuild, authorization.Subscribe)},
			{"alliance-member-subscribe", permit, world(alliance, authorization.Subscribe)},
			{"alliance-nonmember-subscribe", channelDenied, world(removedAlliance, authorization.Subscribe)},
			{"trade-exact-publish", permit, world(trade, authorization.Publish)},
			{"trade-ungranted-subscribe", channelDenied, world(trade, authorization.Subscribe)},
			{"trade-foreign-publish", channelDenied, world(foreignTrade, authorization.Publish)},
			{"dm-unblocked-send", permit, private(actor, clearPeer)},
			{"dm-blocked-owner-to-peer", privateConcealed, private(actor, blockedPeer)},
			{"dm-blocked-peer-to-owner", privateConcealed, private(blockedPeer, actor)},
		}
	}

	// No fixture mutation or user/socket creation in the measured loop.
	// 测量循环不修改夹具，也不创建用户或套接字。
	var tally [decisionKinds]int
	var byCase [10]int
	start := time.Now()
	for round := range rounds {
		for i, item := range fixtures[round%banks] {
			got, err := item.run()
			if err != nil || got != item.want {
				t.Fatalf("round %d case %s: decision %d error %v, want %d and no error", round, item.name, got, err, item.want)
			}
			tally[got]++
			byCase[i]++
		}
	}
	elapsed := time.Since(start)
	if tally != [decisionKinds]int{20000, 20000, 10000} {
		t.Fatalf("unexpected decision counts: %v", tally)
	}
	for i, count := range byCase {
		if count != 5000 {
			t.Fatalf("case %s ran %d times", fixtures[0][i].name, count)
		}
	}
	t.Logf("50,000 logical checks, 8 sealed fixture banks, 1 worker: %d permit, %d channel denied, %d private concealed; measured check loop %s (not SLA)",
		tally[permit], tally[channelDenied], tally[privateConcealed], elapsed)
}
