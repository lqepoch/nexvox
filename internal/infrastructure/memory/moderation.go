package memory

import (
	"context"
	"errors"
	"math"

	"github.com/lqepoch/nexvox/internal/service/moderation"
)

const maxModerationPairs = 4096

// ErrModerationFull reports that a new pair could not be allocated without eviction.
// ErrModerationFull 表示无法在不淘汰记录的情况下分配新的关系对。
var ErrModerationFull = errors.New("memory moderation pair capacity exhausted")

// ModerationRepository is a bounded, process-local moderation authority for proofs.
// ModerationRepository 是用于验证的、有界的进程内私信审核权威。
// It neither survives restart nor shares state across processes.
// 它既不会跨重启保留状态，也不会跨进程共享状态。
type ModerationRepository struct {
	gate        chan struct{}
	auditedOnly bool
	capacity    int
	rows        map[moderation.Pair]moderation.Snapshot
}

var _ moderation.Repository = (*ModerationRepository)(nil)

// NewModerationRepository creates an empty bound store without preallocating any pair.
// NewModerationRepository 创建有容量限制的空仓库，不预先分配关系记录。
func NewModerationRepository(maxPairs int) (*ModerationRepository, error) {
	if maxPairs < 1 || maxPairs > maxModerationPairs {
		return nil, moderation.ErrInvalid
	}
	return &ModerationRepository{
		gate: make(chan struct{}, 1), capacity: maxPairs, rows: make(map[moderation.Pair]moderation.Snapshot),
	}, nil
}

// Load returns the exact pair or an explicit zero-revision missing snapshot.
// Load 返回确切的关系对，缺失时返回明确的零版本快照。
func (r *ModerationRepository) Load(ctx context.Context, pair moderation.Pair) (moderation.Snapshot, error) {
	if !validModerationPair(pair) {
		return moderation.Snapshot{}, moderation.ErrInvalid
	}
	if err := r.lock(ctx); err != nil {
		return moderation.Snapshot{}, err
	}
	defer r.unlock()
	if found, ok := r.rows[pair]; ok {
		return found, nil
	}
	return moderation.Snapshot{Pair: pair}, nil
}

// CompareAndSwap advances exactly one owner's revision and preserves the peer's state.
// CompareAndSwap 仅推进一方的版本，并保留另一方的状态。
// Capacity, malformed state, and context cancellation are never reported as a conflict.
// 容量不足、状态无效及上下文取消均不会被报告为版本冲突。
func (r *ModerationRepository) CompareAndSwap(ctx context.Context, expected uint64, next moderation.Snapshot) error {
	if r != nil && r.auditedOnly {
		return moderation.ErrUnavailable
	}
	if !validModerationSnapshot(expected, next) {
		return moderation.ErrInvalid
	}
	if err := r.lock(ctx); err != nil {
		return err
	}
	defer r.unlock()

	current, exists := r.rows[next.Pair]
	if current.Revision != expected {
		return moderation.ErrConflict
	}
	firstAdvanced := next.First.Revision == current.First.Revision+1 && sameModerationEdge(current.Second, next.Second)
	secondAdvanced := next.Second.Revision == current.Second.Revision+1 && sameModerationEdge(current.First, next.First)
	if !firstAdvanced && !secondAdvanced {
		return moderation.ErrInvalid
	}
	if !exists && len(r.rows) >= r.capacity {
		return ErrModerationFull
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	next.First.MutedUntil = next.First.MutedUntil.UTC()
	next.Second.MutedUntil = next.Second.MutedUntil.UTC()
	// Retain all assigned revisions, including fully cleared records, to prevent stale writes.
	// 保留所有已分配的版本，包括已完全清除的记录，以防过期写入。
	r.rows[next.Pair] = next
	return nil
}

func validModerationPair(pair moderation.Pair) bool {
	return pair.Tenant().String() != "" && pair.First().String() != "" && pair.First().String() < pair.Second().String()
}

func validModerationSnapshot(expected uint64, next moderation.Snapshot) bool {
	return validModerationPair(next.Pair) && expected != math.MaxUint64 && next.Revision == expected+1 &&
		next.First.Revision <= next.Revision && next.Second.Revision == next.Revision-next.First.Revision &&
		validModerationEdge(next.First) && validModerationEdge(next.Second)
}

func validModerationEdge(edge moderation.Edge) bool {
	return edge.Revision != 0 || (!edge.Blocked && edge.MutedUntil.IsZero())
}

func sameModerationEdge(a, b moderation.Edge) bool {
	return a.Revision == b.Revision && a.Blocked == b.Blocked && a.MutedUntil.Equal(b.MutedUntil)
}

func (r *ModerationRepository) lock(ctx context.Context) error {
	if ctx == nil {
		return moderation.ErrInvalid
	}
	if r == nil || r.gate == nil {
		return moderation.ErrUnavailable
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case r.gate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			r.unlock()
			return err
		}
		return nil
	}
}

func (r *ModerationRepository) unlock() { <-r.gate }
