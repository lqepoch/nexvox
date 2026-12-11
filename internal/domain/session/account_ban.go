package session

import (
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// AccountBan describes a recorded admission restriction; zero is unknown.
// AccountBan 描述已记录的准入限制，零值表示未知。
type AccountBan uint8

const (
	// BanAbsent explicitly records no admission ban.
	// BanAbsent 明确记录无准入封禁。
	BanAbsent AccountBan = iota + 1
	// BanTimed records a ban with an exclusive expiry instant.
	// BanTimed 记录带排他性到期时刻的限时封禁。
	BanTimed
	// BanIndefinite records a ban until explicitly lifted.
	// BanIndefinite 记录须明确解除的无限期封禁。
	BanIndefinite
)

// AccountBanObservation is an internal coherent source read, not a credential.
// AccountBanObservation 是内部一致权威读取，不是凭据。
type AccountBanObservation struct {
	Tenant     channel.TenantID
	Subject    message.ID
	Generation Generation
	Revision   uint64
	Rule       AccountBan
	ExpiresAt  time.Time
	ObservedAt time.Time
}
