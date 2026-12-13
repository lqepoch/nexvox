package dynamo

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const (
	ownedDueLeaseTerm = 20 * time.Second
	ownedDueInterval  = 250 * time.Millisecond
)

// RunOwnedAudienceDue runs a single local repair owner without reading or updating Streams.
// RunOwnedAudienceDue 运行一个本地修复所有者，不读写数据流或其检查点。
// It must be called only by the explicitly owned Emulator composition.
// 仅可由显式获得所有权的模拟器组合调用。
func (a *ProtectedWorldAppender) RunOwnedAudienceDue(ctx context.Context, client dueQueryClient, control protectedDueControl,
	controlTable string, route channel.WorldChannelKey, scope worldruntime.ProtectedAudienceDispatchScope,
) error {
	if a == nil || !a.requireAudienceGrant || a.messages == nil || ctx == nil || scope == nil {
		return ErrInvalid
	}
	var key [32]byte
	_, _ = rand.Read(key[:])
	reader, err := newScopedProtectedDueReader(client, a.messages.table, route, key, true)
	if err != nil {
		return err
	}
	store, err := newProtectedDueOwners(control, controlTable, a.messages.table, route, 0)
	if err != nil {
		return err
	}
	owner := "owned-audience-due-" + rand.Text()
	permit, err := store.acquire(ctx, owner, ownedDueLeaseTerm)
	if err != nil {
		return err
	}

	var sweep ownedDueSweep
	ticker := time.NewTicker(ownedDueInterval)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if time.Until(permit.end()) <= 2*requestBudget {
			permit, err = store.renew(ctx, permit, ownedDueLeaseTerm)
			if err != nil {
				return err
			}
		}
		bounded, cancel := context.WithDeadline(ctx, permit.end())
		err := sweep.turn(bounded, time.Now(), permit.epoch, reader.lanePage,
			func(call context.Context, wake ProtectedWorldWake) error {
				issue := reader.dispatchAudience(call, a, wake, owner, scope, permit)
				if errors.Is(issue, ErrInvalidWorldWake) || errors.Is(issue, ErrLeaseLost) {
					return issue
				}
				// Pending, revoked and ambiguous rows retain their durable markers.
				// 待处理、已撤权和结果不明的记录均保留其持久索引。
				return nil
			})
		cancel()
		if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// ownedDueSweep gives each exact lane a turn even while another lane retains a long backlog.
// ownedDueSweep 即使在其他分片长时间积压时，也给每个确切分片一次调度机会。
type ownedDueSweep struct {
	lane  uint8
	state [maxDueShards]ownedDueLane
}

type ownedDueLane struct {
	cutoff time.Time
	resume *dueCheckpoint
	page   protectedWorldDuePage
}

func (s *ownedDueSweep) turn(ctx context.Context, now time.Time, epoch uint64,
	read func(context.Context, uint8, time.Time, uint64, *dueCheckpoint) (protectedWorldDuePage, error),
	attempt func(context.Context, ProtectedWorldWake) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	lane := s.lane
	state := &s.state[lane]
	if len(state.page.wakes) == 0 {
		if state.cutoff.IsZero() {
			state.cutoff = now
		}
		next, err := read(ctx, lane, state.cutoff, epoch, state.resume)
		if err != nil {
			return err
		}
		if len(next.wakes) > duePageLimit {
			return errDueUnavailable
		}
		state.page = next
	}
	if len(state.page.wakes) != 0 {
		wake := state.page.wakes[0]
		if err := attempt(ctx, wake); err != nil {
			return err
		}
		state.page.wakes[0] = ProtectedWorldWake{}
		state.page.wakes = state.page.wakes[1:]
	}
	if len(state.page.wakes) == 0 {
		state.resume = state.page.next
		state.page = protectedWorldDuePage{}
		if state.resume == nil {
			state.cutoff = time.Time{}
		}
	}
	s.lane = (lane + 1) % maxDueShards
	return ctx.Err()
}
