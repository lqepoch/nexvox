package centrifuge

import (
	"strings"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

type typedRoutePlan struct {
	kind            channel.ChannelKind
	wire            string
	needsTradeOffer bool
}

// Legacy and protected World remain separate egress/admission paths. This table
// grants nothing and never enables publication, history, recovery, or presence.
// 旧版和受保护世界保留独立的准入和发送路径；此表不授予任何权限，也不启用发布、
// 历史、恢复或在线状态。
var typedRoutePlans = [...]typedRoutePlan{
	{channel.KindTrade, "tr", true},
	{channel.KindAlliance, "al", false},
	{channel.KindGuild, "gu", false},
	{channel.KindParty, "pa", false},
	{channel.KindRaid, "ra", false},
	{channel.KindMap, "mp", false},
	{channel.KindProximity, "px", false},
	{channel.KindSystem, "sy", false},
}

func validTypedSubscriptions(registry map[channel.ChannelKind]AuthorizeTypedSubscribe) bool {
	if len(registry) > len(typedRoutePlans) {
		return false
	}
	for kind, authorize := range registry {
		if authorize == nil {
			return false
		}
		found := false
		for _, plan := range typedRoutePlans {
			if plan.kind == kind {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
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
	if selected.kind == 0 {
		return invalid, noPlan, channel.ErrInvalidID
	}

	key, err := channel.ParseWorldRoutingKey(selected.kind, parts[2], parts[3], parts[4])
	if err != nil {
		return invalid, noPlan, err
	}
	return key, selected, nil
}
