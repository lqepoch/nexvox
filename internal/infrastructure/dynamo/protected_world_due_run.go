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
	ownedDueAttempts  = 1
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

	var lane uint8
	var next *dueCheckpoint
	var page protectedWorldDuePage
	cutoff := time.Now()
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
		if len(page.wakes) == 0 {
			page, err = reader.lanePage(bounded, lane, cutoff, permit.epoch, next)
			if err != nil {
				cancel()
				return err
			}
		}
		for i := 0; i < ownedDueAttempts && len(page.wakes) > 0 && bounded.Err() == nil; i++ {
			wake := page.wakes[0]
			issue := reader.dispatchAudience(bounded, a, wake, owner, scope, permit)
			if errors.Is(issue, ErrInvalidWorldWake) || errors.Is(issue, ErrLeaseLost) {
				cancel()
				return issue
			}
			// Pending, revoked and ambiguous rows retain their durable markers.
			// 待处理、已撤权和结果不明的记录均保留其持久索引。
			page.wakes = page.wakes[1:]
		}
		finished := bounded.Err()
		cancel()
		if finished != nil {
			return finished
		}
		if len(page.wakes) == 0 {
			next = page.next
			if next == nil {
				lane = (lane + 1) % maxDueShards
				if lane == 0 {
					cutoff = time.Now()
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
