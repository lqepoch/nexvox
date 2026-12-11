// Package message defines immutable chat message values and delivery evidence.
// Package message 定义不可变的聊天消息及其投递凭证。
package message

import (
	"errors"
	"time"
)

var (
	// ErrInvalidID indicates an empty, oversized, or malformed message ID.
	// ErrInvalidID 表示消息标识为空、过长或格式错误。
	ErrInvalidID = errors.New("invalid message ID")

	// ErrInvalidAcceptanceTime indicates missing acceptance time.
	// ErrInvalidAcceptanceTime 表示缺少接收时刻。
	ErrInvalidAcceptanceTime = errors.New("message acceptance time is required")
)

// MaxIDBytes is the maximum encoded message ID length.
// MaxIDBytes 是消息标识编码后的最大字节数。
const MaxIDBytes = 128

// ID uniquely identifies a message within its authoritative scope, independently of a broker offset.
// ID 在其权威作用域内唯一标识消息，不依赖消息代理的偏移量。
type ID struct{ value string }

// ParseID validates a case-sensitive opaque ID without deriving scope or authority.
// ParseID 校验区分大小写的不透明标识，不推断其作用域或权限。
func ParseID(raw string) (ID, error) {
	if len(raw) == 0 || len(raw) > MaxIDBytes {
		return ID{}, ErrInvalidID
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9', c == '-', c == '_':
		default:
			return ID{}, ErrInvalidID
		}
	}
	return ID{value: raw}, nil
}

// String returns the ID in its original spelling.
// String 返回标识的原始写法。
func (id ID) String() string { return id.value }

// Envelope is the immutable data accepted by the message domain. Routing and content policy belong to the use case.
// Envelope 是消息领域接收的不可变数据；路由与内容策略归用例层负责。
type Envelope struct {
	id         ID
	body       string
	acceptedAt time.Time
}

// NewEnvelope records an accepted message without implying persistence, publication, or receipt.
// NewEnvelope 记录已接收消息，但不代表消息已持久化、已发布或已收到回执。
func NewEnvelope(id ID, body string, acceptedAt time.Time) (Envelope, error) {
	switch {
	case id.value == "":
		return Envelope{}, ErrInvalidID
	case acceptedAt.IsZero():
		return Envelope{}, ErrInvalidAcceptanceTime
	default:
		return Envelope{id: id, body: body, acceptedAt: acceptedAt.UTC()}, nil
	}
}

// ID returns the stable domain message identifier.
// ID 返回稳定的领域消息标识。
func (e Envelope) ID() ID { return e.id }

// Body returns the unchanged accepted body.
// Body 返回未经改写的已接收正文。
func (e Envelope) Body() string { return e.body }

// AcceptedAt returns the acceptance time in UTC.
// AcceptedAt 返回 UTC 接收时刻。
func (e Envelope) AcceptedAt() time.Time { return e.acceptedAt }
