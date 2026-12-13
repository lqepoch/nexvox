package report

import (
	"time"

	"github.com/lqepoch/nexvox/internal/domain/message"
)

// Reason is a finite player-visible category, not arbitrary evidence text.
// Reason 是有限的玩家可见类别，不是任意证据文本。
type Reason string

const (
	Spam       Reason = "spam"
	Harassment Reason = "harassment"
	Threat     Reason = "threat"
	Other      Reason = "other"
)

// Valid allows only the defined player report categories.
// Valid 仅允许已定义的玩家举报类别。
func (r Reason) Valid() bool {
	switch r {
	case Spam, Harassment, Threat, Other:
		return true
	default:
		return false
	}
}

// Disposition records a case decision without implying a moderation action was applied.
// Disposition 记录案件结论，不表示已执行任何审核处罚。
type Disposition string

const (
	InsufficientEvidence Disposition = "insufficient_evidence"
	PolicyViolation      Disposition = "policy_violation"
)

// Valid allows only defined terminal decisions.
// Valid 仅允许已定义的终结结论。
func (d Disposition) Valid() bool { return d == InsufficientEvidence || d == PolicyViolation }

// MaxCaseLifetime limits the owned case profile; it does not promise storage TTL deletion at that time.
// MaxCaseLifetime 限制自有案件配置，不承诺存储服务届时已执行 TTL 删除。
const MaxCaseLifetime = 24 * time.Hour

// Case is the body-free revisioned case state, excluding operator and evidence metadata.
// Case 是不含正文的版本化案件状态，不含审核员及证据元数据。
type Case struct {
	ID          message.ID
	Reason      Reason
	Revision    uint64
	OpenedAt    time.Time
	ExpiresAt   time.Time
	ResolvedAt  time.Time
	Disposition Disposition
}

// CasePage returns only current case metadata with a scoped continuation.
// CasePage 仅返回当前案件元数据及限域续页凭据。
type CasePage struct {
	Cases []Case
	Next  string
}

// Valid checks exact lifecycle shape independently of wall-clock freshness.
// Valid 独立于当前时钟检查确切的生命周期结构。
func (c Case) Valid() bool {
	if c.ID == (message.ID{}) || !c.Reason.Valid() || c.OpenedAt.IsZero() ||
		!c.ExpiresAt.After(c.OpenedAt) || c.ExpiresAt.Sub(c.OpenedAt) > MaxCaseLifetime {
		return false
	}
	switch c.Revision {
	case 1:
		return c.ResolvedAt.IsZero() && c.Disposition == ""
	case 2:
		return c.Disposition.Valid() && !c.ResolvedAt.IsZero() &&
			!c.ResolvedAt.Before(c.OpenedAt) && c.ResolvedAt.Before(c.ExpiresAt)
	default:
		return false
	}
}

// Current conceals records at expiry even if the provider has not removed them.
// Current 在到期时隐藏记录，即使提供方尚未删除。
func (c Case) Current(now time.Time) bool {
	return c.Valid() && !now.Before(c.OpenedAt) && now.Before(c.ExpiresAt)
}

// Resolve derives the only terminal mutation; storage still owns authority, CAS and replay.
// Resolve 推导唯一的终结变更；存储层仍负责权限、条件更新和重放。
func (c Case) Resolve(expected uint64, decision Disposition, now time.Time) (Case, error) {
	if !decision.Valid() || expected == 0 {
		return Case{}, ErrInvalid
	}
	if !c.Current(now) {
		return Case{}, ErrNotFound
	}
	if c.Revision != 1 || c.Revision != expected {
		return Case{}, ErrConflict
	}
	c.Revision, c.Disposition, c.ResolvedAt = 2, decision, now.UTC()
	return c, nil
}
