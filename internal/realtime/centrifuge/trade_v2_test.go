package centrifuge

import (
	"context"
	"testing"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestTradeV2RemainsLocalAndExclusive(t *testing.T) {
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	id, _ := channel.ParseChannelID("trade")
	scope, _ := channel.NewWorldScope(tenant, world)
	key, _ := channel.NewRoutingKey(channel.KindTrade, scope, id)
	worldKey, _ := channel.NewRoutingKey(channel.KindWorld, scope, id)
	allow := func(context.Context, Subject, channel.RoutingKey) error { return nil }
	base := Config{TradeV2Route: key, TypedSubscriptions: map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindTrade: allow}}
	if err := validateTradeV2(base); err != nil {
		t.Fatal("valid exact version two profile rejected", err)
	}
	for _, mutate := range []func(*Config){
		func(c *Config) { c.TradeV2Route = worldKey },
		func(c *Config) { c.TypedSubscriptions = nil },
		func(c *Config) { c.TradeHistory = &TradeHistoryConfig{} },
		func(c *Config) { c.ProtectedWorld = &ProtectedWorldConfig{} },
		func(c *Config) { c.AttachBroker = func(*upstream.Node) (func(), error) { return nil, nil } },
	} {
		c := base
		mutate(&c)
		if err := validateTradeV2(c); err == nil {
			t.Fatal("unsupported version two profile accepted")
		}
	}
}
