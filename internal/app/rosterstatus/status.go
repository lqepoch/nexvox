// Package rosterstatus describes bounded chat observations independently of game login.
// rosterstatus 描述与游戏登录分离的有界聊天状态观测。
package rosterstatus

import (
	"context"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// State values describe evidence, not authoritative absence or gameplay activity.
// State 的值描述观测证据，不代表权威离线或游戏内活动。
type State string

const (
	Connected   State = "connected"
	Recent      State = "recent"
	NotObserved State = "not_observed"
	Unknown     State = "unknown"
)

// Member is a visible player's chat state, never a raw client handle or presence record.
// Member 是可见玩家的聊天状态，不包含原始连接句柄或在线记录。
type Member struct {
	Account    identity.UserID
	Connection State
	Activity   State
}

// Activity stores only recent successful chat observations under an exact current event grant.
// Activity 仅在确切且当前的活动授权下保存近期成功聊天的观测。
type Activity interface {
	Mark(context.Context, channel.RoutingKey, identity.RosterStatusSubject) error
	Recent(context.Context, channel.RoutingKey, []identity.RosterStatusSubject) (map[identity.UserID]bool, error)
}
