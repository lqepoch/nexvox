package centrifuge

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestMapAndProximityFreshSubscriptionPoliciesAreDisjoint(t *testing.T) {
	const mapTopic = "v1:mp:team-a:primary:general"
	const proximity = "v1:px:team-a:primary:general"
	for _, tc := range []struct {
		name, own, other string
		kind             channel.ChannelKind
	}{
		{"map", mapTopic, proximity, channel.KindMap},
		{"proximity", proximity, mapTopic, channel.KindProximity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := parseTypedTopic(tc.own)
			if err != nil || key.Kind() != tc.kind {
				t.Fatal("exact typed topic rejected")
			}
			var calls atomic.Int32
			check := func(ctx context.Context, subject Subject, requested channel.RoutingKey) error {
				calls.Add(1)
				if _, ok := ctx.Deadline(); !ok || subject.TenantID != "team-a" || requested != key {
					return context.Canceled
				}
				return nil
			}
			cfg := Config{Authenticate: trustedFixture}
			if tc.kind == channel.KindMap {
				cfg.TypedSubscriptions = map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindMap: check}
			} else {
				cfg.TypedSubscriptions = map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindProximity: check}
			}
			_, endpoint := startFixture(t, cfg)
			peer := openFixture(t, endpoint)
			checkReply(t, peer, 1, "connect", map[string]any{"token": "team-a"}, true)
			foreign := openFixture(t, endpoint)
			checkReply(t, foreign, 1, "connect", map[string]any{"token": "team-b"}, true)
			checkReply(t, foreign, 2, "subscribe", map[string]any{"channel": tc.own}, false)
			for i, body := range []map[string]any{
				{"channel": tc.other},
				{"channel": tc.own + ":extra"},
				{"channel": tc.own, "recoverable": true},
				{"channel": tc.own, "positioned": true},
				{"channel": tc.own, "join_leave": true},
			} {
				checkReply(t, peer, i+2, "subscribe", body, false)
			}
			if calls.Load() != 0 {
				t.Fatal("unsupported or foreign subscription reached the owner")
			}
			checkReply(t, peer, 7, "subscribe", map[string]any{"channel": tc.own}, true)
			checkReply(t, peer, 8, "publish", map[string]any{"channel": tc.own, "data": map[string]string{"marker": "denied"}}, false)
			if calls.Load() != 1 {
				t.Fatal("expected one fresh subscription decision")
			}
		})
	}
}
