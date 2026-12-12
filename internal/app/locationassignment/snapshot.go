package locationassignment

import (
	"context"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// CurrentSlot contains only the current destination and its independent revision.
// CurrentSlot 仅包含当前目标与其独立修订版本。
type CurrentSlot struct {
	Enabled     bool
	Revision    uint64
	Destination channel.ChannelID
}

// Current contains a consistent read of both location slots, not a grant.
// Current 一致读取两个位置槽，不代表授权凭据。
type Current struct {
	Map       CurrentSlot
	Proximity CurrentSlot
}

// Snapshot reads both slots at the same authority boundary used by fresh admission.
// Snapshot 在与新订阅准入相同的权威边界内读取两个分配槽。
func (s *Service) Snapshot(ctx context.Context, actor Player) (Current, error) {
	op, cancel, err := s.operation(ctx)
	if err != nil {
		return Current{}, err
	}
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	now, ok := s.observeLocked(op)
	if !ok {
		return Current{}, ErrUnavailable
	}
	if actor.Scope != s.scope || actor.Account != s.account || !actor.ExpiresAt.After(now) {
		return Current{}, ErrDenied
	}
	read := func(src *slot) CurrentSlot {
		if src == nil {
			return CurrentSlot{}
		}
		return CurrentSlot{Enabled: true, Revision: src.revision, Destination: src.current.ID()}
	}
	out := Current{Map: read(s.mapSlot), Proximity: read(s.proximitySlot)}
	if !timely(op) {
		return Current{}, ErrUnavailable
	}
	return out, nil
}
