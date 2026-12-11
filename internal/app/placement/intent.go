// Package placement models the dormant, transport-neutral placement intent boundary.
// Package placement 表达默认不启用且与传输无关的放置意图边界。
package placement

import (
	"context"
	"errors"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

var (
	// ErrInvalid is a malformed or exhausted intent record.
	// ErrInvalid 表示意图记录格式有误或版本不足。
	ErrInvalid = errors.New("invalid placement intent")
	// ErrMismatch conceals an absent, stale or different target from the caller.
	// ErrMismatch 合并记录缺失、版本过期和目标不一致。
	ErrMismatch = errors.New("placement intent does not match")
	// ErrConflict denotes changed input under an already authorized intent key.
	// ErrConflict 表示已授权的意图键被用于不同的输入。
	ErrConflict = errors.New("placement intent conflicts with its reservation")
	// ErrUncertain does not establish whether the local store changed.
	// ErrUncertain 不证明本地存储是否发生变更。
	ErrUncertain = errors.New("placement admission not confirmed")
)

// Key is a canonical tenant plus bounded application intent identifier.
// Key 由规范租户和有界的应用意图标识组成。
type Key struct {
	Tenant channel.TenantID
	Intent message.ID
}

// Target identifies a previously authorized immutable target configuration.
// This is not a provider queue, credential, or proof of policy authority.
// Target 标识先前授权的不可变目标配置，不是厂商队列、凭证或权限证明。
type Target struct {
	Name  message.ID
	Epoch uint32
}

type phase uint8

const (
	reserved phase = iota + 1
	submissionUncertain
)

// Record is an immutable comparable intent snapshot, not proof of persistence.
// Record 是可比较的不可变意图快照，不证明已持久化。
type Record struct {
	key         Key
	target      Target
	providerID  string
	fingerprint [32]byte
	revision    uint64
	phase       phase
}

// PlanReservation validates an externally assigned ID and fingerprint. It
// creates no storage record; uniqueness and canonicalization are future ports.
// PlanReservation 校验外部提供的标识及摘要。它不创建持久记录；
// 唯一性和规范化仍由未来的接口处理。
func PlanReservation(key Key, target Target, providerID string, fingerprint [32]byte) (Record, error) {
	r := Record{key, target, providerID, fingerprint, 1, reserved}
	if !r.valid() {
		return Record{}, ErrInvalid
	}
	return r, nil
}

func (r Record) valid() bool {
	if r.key.Tenant.String() == "" || r.key.Intent.String() == "" || r.target.Name.String() == "" ||
		r.target.Epoch == 0 || r.fingerprint == ([32]byte{}) || !validProviderID(r.providerID) {
		return false
	}
	// This first slice has only reservation and one irreversible submit mark.
	// 第一阶段只有预留以及不可逆的提交标记。
	return r.phase == reserved && r.revision == 1 || r.phase == submissionUncertain && r.revision == 2
}

func validProviderID(id string) bool {
	if len(id) < 1 || len(id) > 48 {
		return false
	}
	for i := range len(id) {
		c := id[i]
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

// Replay compares against the originally stored target and epoch. The caller
// must first authorize that exact target; pass zero for a revoked or absent
// grant. Never re-resolve to the latest target or expose a conflict to someone
// without access to the original reservation.
// Replay 对比最初记录的目标和代次。调用方必须先核验对该目标的授权；
// 权限撤销或缺失时传入零值。不得重新解析至最新目标，也不得向无权查看
// 原预留的人暴露冲突。
func (r Record) Replay(key Key, authorizedOriginal Target, fingerprint [32]byte) (Record, error) {
	if !r.valid() || r.key != key || r.target != authorizedOriginal {
		return Record{}, ErrMismatch
	}
	if r.fingerprint != fingerprint {
		return Record{}, ErrConflict
	}
	return r, nil
}

// ReservationCAS must compare the exact existing record, never upsert. Only
// the actual single CAS winner may get true,nil; ambiguous outcomes return
// a non-nil error even if ultimately committed. Do not retry beneath this port.
// ReservationCAS 必须比较现有的精确记录，不可插入替代。只有实际唯一 CAS 获胜者可
// 返回 true,nil；即使最终提交，结果不明确时也必须报错。不得在接口内部重试。
type ReservationCAS interface {
	CompareAndSwap(context.Context, Record, Record) (bool, error)
}

// Effect is a proposal, not a provider call or a reusable grant. Activation
// needs a trusted dispatcher that reauthorizes the original target, consumes
// Start in memory at most once, and disables provider/transport retries.
// Effect 是建议，不代表厂商调用或可复用许可。启用需要可信调度器重新核验原目标，
// 在内存中最多消费一次 Start，并关闭厂商及传输层重试。
type Effect struct {
	kind       effectKind
	target     Target
	providerID string
}

type effectKind uint8

const (
	start effectKind = iota + 1
	describe
)

// AdmitStart returns one Start proposal only after a confirmed winning CAS
// from an exact existing reservation. Identity and policy admission are the
// trusted caller's responsibility. This method never calls a provider.
// AdmitStart 仅在精确已有预留记录的 CAS 确认获胜后返回一次 Start 建议；
// 身份及策略准入由可信调用方负责。本方法不调用厂商服务。
func AdmitStart(ctx context.Context, store ReservationCAS, observed Record, key Key, target Target) (Effect, error) {
	if ctx == nil || store == nil || !observed.valid() {
		return Effect{}, ErrInvalid
	}
	if observed.key != key || observed.target != target || observed.phase != reserved {
		return Effect{}, ErrMismatch
	}
	if ctx.Err() != nil {
		return Effect{}, ErrUncertain
	}
	next := observed
	next.revision++
	next.phase = submissionUncertain
	changed, err := store.CompareAndSwap(ctx, observed, next)
	if err != nil || ctx.Err() != nil {
		return Effect{}, ErrUncertain
	}
	if !changed {
		return Effect{}, ErrMismatch
	}
	return Effect{start, observed.target, observed.providerID}, nil
}

// Recover produces only a Describe effect for the already-recorded identity
// and target while active reconciliation is admitted. The caller owns
// authorization and attempt/deadline budgets. Held reconciliation and
// authoritative observations are intentionally not modeled by this slice.
// Recover 仅在允许主动核对时针对记录的标识及目标产生 Describe 建议。
// 调用方负责权限及次数、时限预算；此处不实现暂停核对或权威观察。
func Recover(observed Record, key Key, target Target) (Effect, error) {
	if !observed.valid() {
		return Effect{}, ErrInvalid
	}
	if observed.key != key || observed.target != target || observed.phase != submissionUncertain {
		return Effect{}, ErrMismatch
	}
	return Effect{describe, observed.target, observed.providerID}, nil
}
