package publication

import (
	"encoding/json"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type frameV2 struct {
	ProtocolVersion int       `json:"protocol_version"`
	MessageType     string    `json:"message_type"`
	SenderKind      string    `json:"sender_kind"`
	SenderID        string    `json:"sender_id"`
	TenantID        string    `json:"tenant_id"`
	WorldID         string    `json:"world_id"`
	ChannelKind     string    `json:"channel_kind"`
	ChannelID       string    `json:"channel_id"`
	MessageID       string    `json:"message_id"`
	Body            string    `json:"body"`
	AcceptedAt      time.Time `json:"accepted_at"`
}

// EncodeTradePlayerV2 projects the already-authorized account onto the Trade v2 wire frame.
// EncodeTradePlayerV2 将已获授权的账户投影到交易 v2 传输格式。
func EncodeTradePlayerV2(route channel.RoutingKey, sender string, envelope message.Envelope) ([]byte, error) {
	if route.Kind() != channel.KindTrade {
		return nil, ErrPayload
	}
	return encodeV2(route, sender, envelope, "player_chat", "player", "trade")
}

// EncodeSystemAnnouncementV2 projects the configured service sender onto the System v2 wire frame.
// EncodeSystemAnnouncementV2 将已配置的服务发送者投影到系统 v2 传输格式。
func EncodeSystemAnnouncementV2(route channel.RoutingKey, sender string, envelope message.Envelope) ([]byte, error) {
	if route.Kind() != channel.KindSystem {
		return nil, ErrPayload
	}
	return encodeV2(route, sender, envelope, "system_announcement", "service", "system")
}

// EncodeGroupPlayerV2 projects only an already-authorized grouped player message.
// EncodeGroupPlayerV2 只投影已获得授权的群组玩家消息。
func EncodeGroupPlayerV2(route channel.RoutingKey, sender string, envelope message.Envelope) ([]byte, error) {
	var name string
	switch route.Kind() {
	case channel.KindGuild:
		name = "guild"
	case channel.KindAlliance:
		name = "alliance"
	case channel.KindParty:
		name = "party"
	case channel.KindRaid:
		name = "raid"
	case channel.KindEvent:
		name = "event"
	default:
		return nil, ErrPayload
	}
	return encodeV2(route, sender, envelope, "player_chat", "player", name)
}

func encodeV2(route channel.RoutingKey, sender string, envelope message.Envelope, messageType, senderKind, channelKind string) ([]byte, error) {
	if !route.Valid() || envelope.ID().String() == "" || envelope.AcceptedAt().IsZero() {
		return nil, ErrPayload
	}
	if _, err := message.ParseID(sender); err != nil {
		return nil, ErrPayload
	}
	body := envelope.Body()
	if len(body) > MaxBytes {
		return nil, ErrPayload
	}
	data, err := json.Marshal(frameV2{
		ProtocolVersion: 2, MessageType: messageType, SenderKind: senderKind, SenderID: sender,
		TenantID: route.Scope().Tenant().String(), WorldID: route.Scope().World().String(),
		ChannelKind: channelKind, ChannelID: route.ID().String(), MessageID: envelope.ID().String(),
		Body: body, AcceptedAt: envelope.AcceptedAt().UTC(),
	})
	if err != nil || len(data) > MaxBytes {
		return nil, ErrPayload
	}
	return data, nil
}
