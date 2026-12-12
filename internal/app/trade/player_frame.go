package trade

import (
	"encoding/json"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type playerFrame struct {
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

// The verified account is the sender. No character or display name is inferred.
// 经过验证的账户是发送方；不推断角色或显示名称。
func encodePlayerFrame(actor Player, key channel.RoutingKey, envelope message.Envelope) ([]byte, error) {
	return json.Marshal(playerFrame{
		ProtocolVersion: 2, MessageType: "player_chat", SenderKind: "player", SenderID: actor.Subject,
		TenantID: key.Scope().Tenant().String(), WorldID: key.Scope().World().String(), ChannelKind: "trade", ChannelID: key.ID().String(),
		MessageID: envelope.ID().String(), Body: envelope.Body(), AcceptedAt: envelope.AcceptedAt().UTC(),
	})
}
