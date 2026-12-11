package message

import "errors"

// ErrInvalidTransition indicates missing or out-of-order delivery evidence.
// ErrInvalidTransition 表示投递凭证缺失或顺序错误。
var ErrInvalidTransition = errors.New("invalid message delivery transition")

// Milestone names one witnessed delivery event; it is not a guarantee about another event.
// Milestone 表示一个有凭证的投递事件，不保证其他事件已经发生。
type Milestone uint8

const (
	// Accepted records that the acceptance fence passed.
	// Accepted 表示消息已通过接收校验关口。
	Accepted Milestone = iota + 1
	// Persisted records that the durable write committed.
	// Persisted 表示持久化写入已提交。
	Persisted
	// Published records that the messaging transport acknowledged publication.
	// Published 表示消息传输层确认已发布。
	Published
	// Delivered records an explicit application receipt.
	// Delivered 表示收到明确的应用层送达回执。
	Delivered
	// Read records an explicit read receipt.
	// Read 表示收到明确的已读回执。
	Read
)

// Delivery is a value snapshot of evidence for one delivery path, not a shared receipt ledger.
// Delivery 是单条投递路径的凭证快照，不是共享的回执账本。
type Delivery struct {
	requirePersistence bool
	evidence           uint8
}

// StartDelivery records only acceptance and whether publication requires a durable write.
// StartDelivery 只记录接收事件，以及发布前是否要求持久化写入。
func StartDelivery(requirePersistence bool) Delivery {
	return Delivery{requirePersistence: requirePersistence, evidence: 1}
}

// Has reports whether the snapshot contains evidence for the given milestone.
// Has 报告快照中是否有指定事件的凭证。
func (d Delivery) Has(m Milestone) bool {
	return m >= Accepted && m <= Read && d.evidence&(1<<(m-1)) != 0
}

// Record returns a new snapshot for valid evidence and treats replay of recorded evidence as a no-op.
// Record 对有效凭证返回新快照；重复记录已有凭证不改变快照。
func (d Delivery) Record(m Milestone) (Delivery, error) {
	if !d.Has(Accepted) || m < Accepted || m > Read {
		return d, ErrInvalidTransition
	}
	if d.Has(m) {
		return d, nil
	}

	// An ephemeral publication must not create or acquire a persisted claim.
	// 临时消息的发布不得产生或补记持久化声明。
	allowed := false
	switch m {
	case Persisted:
		allowed = d.requirePersistence
	case Published:
		allowed = !d.requirePersistence || d.Has(Persisted)
	case Delivered:
		allowed = d.Has(Published)
	case Read:
		allowed = d.Has(Delivered)
	}
	if !allowed {
		return d, ErrInvalidTransition
	}
	d.evidence |= 1 << (m - 1)
	return d, nil
}
