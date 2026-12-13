package centrifuge

import (
	"context"
	"errors"
	"strings"
	"testing"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestTypedRoutePlanGoldenAndExactAuthority(t *testing.T) {
	tenant, _ := channel.ParseTenantID("team-a")
	world, _ := channel.ParseWorldID("primary")
	id, _ := channel.ParseChannelID("same-name")
	scope, _ := channel.NewWorldScope(tenant, world)
	legacy, _ := channel.NewWorldChannelKey(tenant, world, id)
	const worldTopic = "world:team-a:primary:same-name"
	if got, err := WorldTopic(legacy); got != worldTopic || err != nil {
		t.Fatalf("legacy World bytes changed: %q, %v", got, err)
	}
	worldKey, _ := channel.NewRoutingKey(channel.KindWorld, scope, id)
	if got, err := encodeTypedRoute(worldKey); got != "" || !errors.Is(err, channel.ErrInvalidID) {
		t.Fatal("typed World alias was introduced")
	}
	golden := []struct {
		topic string
		kind  channel.ChannelKind
	}{
		{"v1:tr:team-a:primary:same-name", channel.KindTrade},
		{"v1:al:team-a:primary:same-name", channel.KindAlliance},
		{"v1:gu:team-a:primary:same-name", channel.KindGuild},
		{"v1:pa:team-a:primary:same-name", channel.KindParty},
		{"v1:ra:team-a:primary:same-name", channel.KindRaid},
		{"v1:mp:team-a:primary:same-name", channel.KindMap},
		{"v1:px:team-a:primary:same-name", channel.KindProximity},
		{"v1:sy:team-a:primary:same-name", channel.KindSystem},
	}
	if len(typedRoutePlans) != len(golden) {
		t.Fatal("typed wire namespace surface changed")
	}
	sub := Subject{TenantID: "team-a", UserID: "owned"}
	ctx := t.Context()
	marker := errors.New("synthetic exact owner outcome")
	var observed []channel.ChannelKind
	hook := func(kind channel.ChannelKind) AuthorizeTypedSubscribe {
		return func(gotContext context.Context, subject Subject, key channel.RoutingKey) error {
			t.Helper()
			want, _ := channel.NewRoutingKey(kind, scope, id)
			if gotContext != ctx || subject != sub || key != want {
				t.Fatal("authority saw rewritten scope or identity")
			}
			observed = append(observed, kind)
			return marker
		}
	}
	cfg := Config{
		TypedSubscriptions: map[channel.ChannelKind]AuthorizeTypedSubscribe{
			channel.KindTrade:     hook(channel.KindTrade),
			channel.KindAlliance:  hook(channel.KindAlliance),
			channel.KindGuild:     hook(channel.KindGuild),
			channel.KindParty:     hook(channel.KindParty),
			channel.KindRaid:      hook(channel.KindRaid),
			channel.KindMap:       hook(channel.KindMap),
			channel.KindProximity: hook(channel.KindProximity),
			channel.KindSystem:    hook(channel.KindSystem),
		},
		AuthorizeSubscribe: func(gotContext context.Context, subject Subject, key channel.WorldChannelKey) error {
			t.Helper()
			if gotContext != ctx || subject != sub || key != legacy {
				t.Fatal("legacy World authority changed")
			}
			observed = append(observed, channel.KindWorld)
			return marker
		},
	}
	checkDenied := func(cfg Config, event upstream.SubscribeEvent) {
		t.Helper()
		before := len(observed)
		if err := authorizeStream(ctx, cfg, sub, event); err != upstream.ErrorPermissionDenied || len(observed) != before {
			t.Fatal("denied route consulted an authority or was not concealed")
		}
	}
	for _, tc := range golden {
		want, _ := channel.NewRoutingKey(tc.kind, scope, id)
		key, err := parseTypedTopic(tc.topic)
		if err != nil || key != want {
			t.Fatalf("golden decode failed for kind %d: %v", tc.kind, err)
		}
		if got, err := encodeTypedRoute(key); got != tc.topic || err != nil {
			t.Fatalf("golden encode changed kind %d: %v", tc.kind, err)
		}
		plain := upstream.SubscribeEvent{Channel: tc.topic}
		before := len(observed)
		if err := authorizeStream(ctx, cfg, sub, plain); err != marker || len(observed) != before+1 || observed[before] != tc.kind {
			t.Fatalf("kind %d did not reach its authority exactly once", tc.kind)
		}
		for _, flagged := range []upstream.SubscribeEvent{
			{Channel: strings.Replace(tc.topic, "team-a", "team-b", 1)},
			{Channel: tc.topic, Positioned: true},
			{Channel: tc.topic, Recoverable: true},
			{Channel: tc.topic, JoinLeave: true},
			{Channel: tc.topic, Type: upstream.SubscriptionTypeMap},
		} {
			checkDenied(cfg, flagged)
		}
		checkDenied(Config{}, plain)
	}
	for _, unknown := range []string{"v1:wo:team-a:primary:same-name", "v1:TR:team-a:primary:same-name",
		"v2:tr:team-a:primary:same-name", "v1:tr:team-a::same-name", "v1:tr:team-a:primary:bad:component", "unrecognized"} {
		checkDenied(cfg, upstream.SubscribeEvent{Channel: unknown})
	}
	if err := authorizeStream(ctx, cfg, sub, upstream.SubscribeEvent{Channel: worldTopic}); err != marker ||
		len(observed) != len(golden)+1 || observed[len(golden)] != channel.KindWorld {
		t.Fatal("legacy World did not reach only its original authority")
	}

	cfg.TradeV2Route, _ = channel.NewRoutingKey(channel.KindTrade, scope, id)
	trade := golden[0].topic
	checkDenied(cfg, upstream.SubscribeEvent{Channel: trade})
	checkDenied(cfg, upstream.SubscribeEvent{Channel: trade, Data: []byte(`{ "protocol_version":2}`)})
	checkDenied(cfg, upstream.SubscribeEvent{Channel: trade, Recoverable: true, Data: []byte(tradeV2Offer)})
	before := len(observed)
	if err := authorizeStream(ctx, cfg, sub, upstream.SubscribeEvent{Channel: trade, Data: []byte(tradeV2Offer)}); err != marker ||
		len(observed) != before+1 || observed[before] != channel.KindTrade {
		t.Fatal("Trade offer bypassed or missed current authority")
	}
}

func TestProtectedWorldRejectsEachTypedSubscribeSlot(t *testing.T) {
	bind := func(context.Context, string) (identity.SessionReference, error) {
		t.Error("constructor invoked the protected identity binder")
		return identity.SessionReference{}, errors.New("unexpected bind")
	}
	protected := &ProtectedWorldConfig{
		Admit: func() (context.Context, func(), bool) {
			t.Error("constructor acquired a protected admission lease")
			return nil, nil, false
		},
		Bind: bind,
		Authorize: func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error {
			t.Error("constructor invoked the protected World authorizer")
			return errors.New("unexpected authorization")
		},
	}
	hook := func(context.Context, Subject, channel.RoutingKey) error {
		t.Error("constructor invoked a typed authorizer")
		return errors.New("unexpected authorization")
	}
	cases := []struct {
		name string
		set  func(*Config)
	}{
		{"trade", func(cfg *Config) {
			cfg.TypedSubscriptions = map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindTrade: hook}
		}},
		{"alliance", func(cfg *Config) {
			cfg.TypedSubscriptions = map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindAlliance: hook}
		}},
		{"guild", func(cfg *Config) {
			cfg.TypedSubscriptions = map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindGuild: hook}
		}},
		{"party", func(cfg *Config) {
			cfg.TypedSubscriptions = map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindParty: hook}
		}},
		{"raid", func(cfg *Config) {
			cfg.TypedSubscriptions = map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindRaid: hook}
		}},
		{"map", func(cfg *Config) {
			cfg.TypedSubscriptions = map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindMap: hook}
		}},
		{"proximity", func(cfg *Config) {
			cfg.TypedSubscriptions = map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindProximity: hook}
		}},
		{"system", func(cfg *Config) {
			cfg.TypedSubscriptions = map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindSystem: hook}
		}},
	}
	if len(cases) != len(typedRoutePlans) {
		t.Fatal("test must exercise every live typed namespace")
	}
	adapter, err := New(Config{ProtectedWorld: protected})
	if err != nil {
		t.Fatalf("protected-only configuration rejected: %v", err)
	}
	tenant, _ := channel.ParseTenantID("protected-tenant")
	world, _ := channel.ParseWorldID("protected-world")
	room, _ := channel.ParseChannelID("protected-room")
	route, err := channel.NewWorldChannelKey(tenant, world, room)
	if err != nil {
		t.Fatal(err)
	}
	if err := adapter.Publish(t.Context(), route, []byte(`{"message":"fixture"}`)); err == nil {
		t.Fatal("protected server publication must remain disabled without an active-recipient fence")
	}
	if err := adapter.Shutdown(t.Context()); err != nil {
		t.Fatalf("protected-only adapter shutdown: %v", err)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{ProtectedWorld: protected}
			tc.set(&cfg)
			adapter, err := New(cfg)
			if adapter != nil {
				_ = adapter.Shutdown(t.Context())
			}
			if adapter != nil || err == nil || err.Error() != "centrifuge: protected world authentication requires exclusive configuration" {
				t.Fatalf("mixed protected and typed configuration was not rejected at startup: %v", err)
			}
		})
	}
}

func TestTypedSubscriptionsAreClosedAndOwned(t *testing.T) {
	allow := func(context.Context, Subject, channel.RoutingKey) error { return nil }
	for _, registration := range []map[channel.ChannelKind]AuthorizeTypedSubscribe{
		{channel.KindWorld: allow}, {channel.ChannelKind(255): allow}, {channel.KindGuild: nil},
	} {
		if a, err := New(Config{Authenticate: trustedFixture, TypedSubscriptions: registration}); err == nil || a != nil {
			t.Fatal("invalid typed registration was activated")
		}
	}
	registry := map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindGuild: allow}
	_, endpoint := startFixture(t, Config{Authenticate: trustedFixture, TypedSubscriptions: registry})
	delete(registry, channel.KindGuild)
	registry[channel.KindAlliance] = allow
	peer := openFixture(t, endpoint)
	checkReply(t, peer, 1, "connect", map[string]any{"token": "team-a"}, true)
	checkReply(t, peer, 2, "subscribe", map[string]any{"channel": "v1:gu:team-a:primary:same-name"}, true)
	checkReply(t, peer, 3, "subscribe", map[string]any{"channel": "v1:al:team-a:primary:same-name"}, false)
}
