package centrifuge

import (
	"strings"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

type typedRoutePlan struct {
	kind            channel.ChannelKind
	wire            string
	subscribe       func(*Config) AuthorizeTypedSubscribe
	needsTradeOffer bool
}

// Legacy and protected World remain separate egress/admission paths. This table
// grants nothing and never enables publication, history, recovery, or presence.
// 旧版和受保护世界保留独立的准入和发送路径；此表不授予任何权限，也不启用发布、
// 历史、恢复或在线状态。
var typedRoutePlans = [...]typedRoutePlan{
	{channel.KindTrade, "tr", func(c *Config) AuthorizeTypedSubscribe { return c.AuthorizeTradeSubscribe }, true},
	{channel.KindAlliance, "al", func(c *Config) AuthorizeTypedSubscribe { return c.AuthorizeAllianceSubscribe }, false},
	{channel.KindGuild, "gu", func(c *Config) AuthorizeTypedSubscribe { return c.AuthorizeGuildSubscribe }, false},
	{channel.KindParty, "pa", func(c *Config) AuthorizeTypedSubscribe { return c.AuthorizePartySubscribe }, false},
	{channel.KindRaid, "ra", func(c *Config) AuthorizeTypedSubscribe { return c.AuthorizeRaidSubscribe }, false},
	{channel.KindMap, "mp", func(c *Config) AuthorizeTypedSubscribe { return c.AuthorizeMapSubscribe }, false},
	{channel.KindProximity, "px", func(c *Config) AuthorizeTypedSubscribe { return c.AuthorizeProximitySubscribe }, false},
	{channel.KindSystem, "sy", func(c *Config) AuthorizeTypedSubscribe { return c.AuthorizeSystemSubscribe }, false},
}

// TradeTopic encodes only an exact world-scoped Trade route in a disjoint namespace.
// TradeTopic 仅将确切且限于单个世界的交易路由编码到独立命名空间。
func TradeTopic(key channel.RoutingKey) (string, error) {
	if key.Kind() != channel.KindTrade {
		return "", channel.ErrInvalidID
	}
	return encodeTypedRoute(key)
}

func encodeTypedRoute(key channel.RoutingKey) (string, error) {
	if !key.Valid() {
		return "", channel.ErrInvalidID
	}
	for _, plan := range typedRoutePlans {
		if plan.kind == key.Kind() {
			scope := key.Scope()
			return "v1:" + plan.wire + ":" + scope.Tenant().String() + ":" + scope.World().String() + ":" + key.ID().String(), nil
		}
	}
	return "", channel.ErrInvalidID
}

func parseTypedTopic(topic string) (channel.RoutingKey, error) {
	key, _, err := decodeTypedRoute(topic)
	return key, err
}

func decodeTypedRoute(topic string) (channel.RoutingKey, typedRoutePlan, error) {
	invalid, noPlan := channel.RoutingKey{}, typedRoutePlan{}
	if len(topic) > maxChannelSize {
		return invalid, noPlan, channel.ErrInvalidID
	}
	parts := strings.SplitN(topic, ":", 5)
	if len(parts) != 5 || parts[0] != "v1" {
		return invalid, noPlan, channel.ErrInvalidID
	}
	var selected typedRoutePlan
	for _, plan := range typedRoutePlans {
		if plan.wire == parts[1] {
			selected = plan
			break
		}
	}
	if selected.subscribe == nil {
		return invalid, noPlan, channel.ErrInvalidID
	}

	tenant, err := channel.ParseTenantID(parts[2])
	if err != nil {
		return invalid, noPlan, err
	}
	world, err := channel.ParseWorldID(parts[3])
	if err != nil {
		return invalid, noPlan, err
	}
	id, err := channel.ParseChannelID(parts[4])
	if err != nil {
		return invalid, noPlan, err
	}
	scope, ok := channel.NewWorldScope(tenant, world)
	if !ok {
		return invalid, noPlan, channel.ErrInvalidID
	}
	key, ok := channel.NewRoutingKey(selected.kind, scope, id)
	if !ok {
		return invalid, noPlan, channel.ErrInvalidID
	}
	return key, selected, nil
}
