package centrifuge

import (
	"errors"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const tradeV2Offer = `{"protocol_version":2}`

func validateTradeV2(cfg Config) error {
	configuredRoute := cfg.TradeV2Route
	if configuredRoute == (channel.RoutingKey{}) {
		return nil
	}
	if !configuredRoute.Valid() || configuredRoute.Kind() != channel.KindTrade || cfg.TypedSubscriptions[channel.KindTrade] == nil ||
		cfg.AttachBroker != nil || cfg.TradeHistory != nil || cfg.ProtectedWorld != nil {
		return errors.New("centrifuge: trade version two requires one local route without history")
	}
	return nil
}

func acceptsTradeV2Offer(configured, key channel.RoutingKey, data []byte) bool {
	// Version one preserves native subscribe data behavior. Version two uses a
	// single exact bounded offer; the existing authorization still follows it.
	// 版本一保持原有订阅数据行为；版本二只接受一个确切有界的声明，之后仍执行现有授权。
	return configured == (channel.RoutingKey{}) ||
		configured == key && len(data) == len(tradeV2Offer) && string(data) == tradeV2Offer
}

func tradeV2Reply(configured channel.RoutingKey, topic string) upstream.SubscribeReply {
	if configured != (channel.RoutingKey{}) {
		want, err := TradeTopic(configured)
		if err == nil && want == topic {
			return upstream.SubscribeReply{Options: upstream.SubscribeOptions{Data: []byte(tradeV2Offer)}}
		}
	}
	return upstream.SubscribeReply{}
}
