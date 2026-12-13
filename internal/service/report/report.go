// Package report defines scoped case operations using exact evidence references.
// report 包定义使用确切证据引用的限域案件操作。
package report

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/domain/session"
)

var (
	// ErrInvalid denotes malformed command syntax.
	// ErrInvalid 表示命令格式错误。
	ErrInvalid = errors.New("invalid report request")
	// ErrNotFound conceals absent, foreign, unauthorized or invisible evidence.
	// ErrNotFound 隐藏不存在、跨租户、未授权或不可见的证据。
	ErrNotFound = errors.New("report target not found")
	// ErrConflict denotes changed logical input for a presently authorized retry.
	// ErrConflict 表示当前获授权的重试改变了逻辑输入。
	ErrConflict = errors.New("report replay conflict")
	// ErrUnavailable denotes uncertain authority or commit outcome.
	// ErrUnavailable 表示不能确认权限或提交结果。
	ErrUnavailable = errors.New("report acceptance unconfirmed")
)

// Action is a separately authorized operation. Zero and unknown values never grant it.
// Action 是独立授权的操作；零值和未知值绝不授予权限。
type Action uint8

// Submit is explicit permission to report a currently visible target.
// Submit 表示举报当前可见目标的明确权限。
const Submit Action = 1

// Actor is an authenticated tenant-local account with a fixed issued generation.
// Actor 是带固定签发代次的已认证租户账户。
type Actor struct {
	Tenant     channel.TenantID
	Subject    string
	Generation session.Generation
}

// Reference names only an exact immutable message location.
// Reference 仅指定确切、不可变的消息位置。
type Reference struct {
	Route channel.WorldChannelKey
	ID    message.ID
}

// Command contains an immutable reference, a finite reason, and an exact retry key.
// Command 包含不可变引用、有限原因和确切重试键。
type Command struct {
	Target   Reference
	RetryKey message.ID
	Reason   Reason
}

// AuditIntent is an internal minimal event seed, not operator attribution or
// commit-time evidence. It contains no raw actor, target, body or credential.
// AuditIntent 是内部最小事件输入，不代表操作者归属或提交时刻证据；
// 不含原始主体、目标、正文或凭据。
type AuditIntent struct {
	Version   uint8
	Action    Action
	Operation [32]byte
}

// Prepared is a trusted transaction input, never a payload to log or return.
// Prepared 是可信事务输入，绝不得记录到日志或返回给调用方。
type Prepared struct {
	actor  Actor
	target Reference
	reason Reason
	audit  AuditIntent
	digest [32]byte
}

// Actor returns trusted authentication facts, not a current permission grant.
// Actor 返回可信认证事实，不是当前权限许可。
func (p Prepared) Actor() Actor { return p.actor }

// Target returns the exact reference requiring authoritative metadata visibility.
// Target 返回需要权威元数据可见性校验的确切引用。
func (p Prepared) Target() Reference { return p.target }

// Reason returns the finite case category, never player-supplied free text.
// Reason 返回有限案件类别，不返回玩家自由文本。
func (p Prepared) Reason() Reason { return p.reason }

// Audit returns an internal fixed-field audit seed carrying the required action.
// Audit 返回包含必需操作的固定字段内部审计输入。
func (p Prepared) Audit() AuditIntent { return p.audit }

// Digest returns the canonical command fingerprint bound to the operation.
// Digest 返回绑定到该操作的规范命令指纹。
func (p Prepared) Digest() [32]byte { return p.digest }

// CommitReceipt attests the exact command after a confirmed transaction.
// CommitReceipt 为已确认事务中的确切命令提供凭据。
type CommitReceipt struct {
	Operation, Digest [32]byte
	ReportID          message.ID
}

// Committer must use one owning transaction to confirm current tenant/account,
// issued generation, independently explicit Submit permission, and exact
// currently visible persisted evidence metadata BEFORE consulting a receipt.
// A body/page read, a client claim or an old visibility check is not evidence.
// Exact replay returns the original receipt; changed input conflicts only
// after current authorization/evidence. New acceptance atomically records
// the report, audit event and immutable receipt. Missing/foreign/hidden or
// denied evidence returns ErrNotFound; uncertainty returns ErrUnavailable.
// Committer 必须由同一事务先校验当前租户账户、签发代次、独立的 Submit 许可及
// 确切的持久化证据元数据可见性，再查询回执。正文、分页、客户端声明或旧可见性均非证据。
// 原样重放返回原回执，输入变更只能在当前权限及证据确认后报告冲突。
// 新接收必须原子写入举报、审计事件及不可变回执；隐藏或拒绝统一为 ErrNotFound，
// 不确定则返回 ErrUnavailable。
type Committer interface {
	CommitAuthorizedReport(context.Context, Prepared) (CommitReceipt, error)
}

// Service delegates one authorized transaction. It owns no persistence
// or retry loop. On ambiguous failure only exact caller retry can reconcile.
// Service 委托一个授权事务，不拥有存储或重试循环。不确定失败只能由调用方原样重试处理。
type Service struct {
	commit Committer
	key    [32]byte
	budget time.Duration
}

// New requires an independently managed nonzero key and a finite operation
// budget. Preserve the key throughout the receipt horizon; rotation is not implemented.
// New 要求独立管理的非零密钥及有界时限；回执保留期内须保持密钥不变，未实现轮换。
func New(commit Committer, key [32]byte, budget time.Duration) (*Service, error) {
	if commit == nil || key == ([32]byte{}) || budget <= 0 || budget > 3*time.Second {
		return nil, ErrInvalid
	}
	return &Service{commit: commit, key: key, budget: budget}, nil
}

// Apply returns only an opaque report ID, never evidence or a claim of delivery.
// Apply 仅返回不透明举报标识，不返回证据，也不声称送达。
func (s *Service) Apply(ctx context.Context, actor Actor, cmd Command) (message.ID, error) {
	if s == nil || s.commit == nil || ctx == nil || ctx.Err() != nil {
		return message.ID{}, ErrUnavailable
	}
	if _, err := message.ParseID(actor.Subject); err != nil || actor.Generation == 0 || actor.Tenant.String() == "" ||
		(cmd.Target.Route.Valid() && actor.Tenant != cmd.Target.Route.Tenant()) {
		return message.ID{}, ErrNotFound
	}
	if !cmd.Target.Route.Valid() || cmd.Target.ID.String() == "" || cmd.RetryKey.String() == "" || !cmd.Reason.Valid() {
		return message.ID{}, ErrInvalid
	}
	op, cancel := context.WithTimeout(ctx, s.budget)
	defer cancel()
	p := s.prepare(actor, cmd)
	if !withinBudget(op, time.Now()) {
		return message.ID{}, ErrUnavailable
	}
	result, err := s.commit.CommitAuthorizedReport(op, p)
	// The timer may not have delivered cancellation yet. A late receipt is
	// unconfirmed to this caller, not a rollback or permission to retry internally.
	// 定时器可能尚未发布取消；迟到回执对此调用方未确认，不代表回滚，也不允许内部重试。
	if !withinBudget(op, time.Now()) {
		return message.ID{}, ErrUnavailable
	}
	switch {
	case errors.Is(err, ErrNotFound):
		return message.ID{}, ErrNotFound
	case errors.Is(err, ErrConflict):
		return message.ID{}, ErrConflict
	case err != nil || result.ReportID.String() == "" || result.Operation != p.audit.Operation || result.Digest != p.digest:
		return message.ID{}, ErrUnavailable
	default:
		return result.ReportID, nil
	}
}

func withinBudget(ctx context.Context, now time.Time) bool {
	deadline, ok := ctx.Deadline()
	return ok && ctx.Err() == nil && now.Before(deadline)
}

func (s *Service) prepare(actor Actor, cmd Command) Prepared {
	// Target is deliberately excluded from the actor/operation scoped lookup key.
	// 目标不参与主体及操作作用域下的回执查询键。
	operation := s.mac("nexvox-report-operation-v1", actor.Tenant.String(), actor.Subject, cmd.RetryKey.String())
	r := cmd.Target.Route
	target := s.mac("nexvox-report-command-v2", string(operation[:]), r.Tenant().String(), r.World().String(), r.Channel().String(),
		cmd.Target.ID.String(), string(cmd.Reason))
	return Prepared{actor: actor, target: cmd.Target, reason: cmd.Reason, audit: AuditIntent{Version: 1, Action: Submit, Operation: operation}, digest: target}
}

func (s *Service) mac(domain string, fields ...string) [32]byte {
	h := hmac.New(sha256.New, s.key[:])
	_, _ = h.Write([]byte(domain))
	var size [8]byte
	for _, field := range fields {
		binary.BigEndian.PutUint64(size[:], uint64(len(field)))
		_, _ = h.Write(size[:])
		_, _ = h.Write([]byte(field))
	}
	var out [32]byte
	h.Sum(out[:0])
	return out
}
