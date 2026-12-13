// Package publication encodes the shared JSON frame used to admit and publish messages.
// publication 包编码消息准入及发布共同使用的 JSON 帧。
package publication

import (
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/lqepoch/nexvox/internal/domain/message"
)

// MaxBytes matches the current Centrifuge application JSON limit.
// MaxBytes 与当前 Centrifuge 应用层 JSON 大小上限一致。
const MaxBytes = 16 * 1024

// ErrPayload reports unsupported application JSON.
// ErrPayload 表示应用层 JSON 不受支持。
var ErrPayload = errors.New("invalid outbox publication payload")

type frame struct {
	MessageID  string    `json:"message_id"`
	Body       string    `json:"body"`
	AcceptedAt time.Time `json:"accepted_at"`
	Reply      bool      `json:"reply,omitempty"`
}

// Encode validates and encodes the exact application JSON envelope.
// The byte limit applies after escaping, not just to the original body.
// Encode 校验并编码实际发送的应用层 JSON 信封。字节上限适用于
// 转义后的完整结果，而不只适用于输入正文。
func Encode(envelope message.Envelope) ([]byte, error) {
	body := envelope.Body()
	if envelope.ID().String() == "" || envelope.AcceptedAt().IsZero() ||
		len(body) > MaxBytes || !utf8.ValidString(body) {
		return nil, ErrPayload
	}
	data, err := json.Marshal(frame{
		MessageID: envelope.ID().String(), Body: body, AcceptedAt: envelope.AcceptedAt().UTC(), Reply: envelope.IsReply(),
	})
	if err != nil || len(data) > MaxBytes {
		return nil, ErrPayload
	}
	return data, nil
}
