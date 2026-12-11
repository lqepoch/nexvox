package channel

import "errors"

var (
	// ErrPrivateSelfPair means both sides identify the same local participant.
	// ErrPrivateSelfPair 表示两端为同一本地参与者。
	ErrPrivateSelfPair = errors.New("private channel participants must be distinct")

	// ErrPrivateCrossTenant means the participants are not in the same tenant.
	// ErrPrivateCrossTenant 表示参与者不在同一租户内。
	ErrPrivateCrossTenant = errors.New("private channel participants must share a tenant")
)

// PrivateParticipant identifies a canonical local account within a tenant.
// PrivateParticipant 标识租户内的规范本地账户。
// It represents identity only, not membership, a grant, or a credential.
// 它仅表示身份，不代表成员资格、授权或凭证。
type PrivateParticipant struct {
	tenant  TenantID
	account string
}

// NewPrivateParticipant pairs a checked tenant with a case-sensitive local account ID.
// NewPrivateParticipant 将已检查的租户与区分大小写的本地账户标识绑定。
// Authorization callers must obtain both identities from trusted local records.
// 授权调用方必须从可信本地记录取得双方身份。
func NewPrivateParticipant(tenant TenantID, account string) (PrivateParticipant, error) {
	if tenant.String() == "" {
		return PrivateParticipant{}, ErrInvalidID
	}
	if err := validateComponent("account", account); err != nil {
		return PrivateParticipant{}, err
	}
	return PrivateParticipant{tenant: tenant, account: account}, nil
}

// Tenant returns the participant's immutable tenant ID.
// Tenant 返回参与者不可变的租户标识。
func (p PrivateParticipant) Tenant() TenantID { return p.tenant }

// Account returns the canonical local account ID without normalizing it.
// Account 返回规范本地账户标识，不做规范化转换。
func (p PrivateParticipant) Account() string { return p.account }

// PrivatePair is a comparable, tenant-scoped identity of an unordered participant pair.
// PrivatePair 是可比较、限定于租户内的无序参与者对标识。
// This type does not encode sender, block direction, grants or a wire/storage format.
// 此类型不编码发送方、拉黑方向、授权或传输与存储格式。
type PrivatePair struct {
	tenant TenantID
	low    string
	high   string
}

// NewPrivatePair rejects uninitialized, self or cross-tenant pairs.
// NewPrivatePair 拒绝未初始化、自身对自身或跨租户的参与者对。
// It sorts the same-tenant accounts by original ASCII bytes and never normalizes them.
// 对同租户账户按原始 ASCII 字节排序，不做规范化转换。
func NewPrivatePair(a, b PrivateParticipant) (PrivatePair, error) {
	if a.tenant.String() == "" || b.tenant.String() == "" || a.account == "" || b.account == "" {
		return PrivatePair{}, ErrInvalidID
	}
	if a.tenant != b.tenant {
		return PrivatePair{}, ErrPrivateCrossTenant
	}
	if a.account == b.account {
		return PrivatePair{}, ErrPrivateSelfPair
	}
	return PrivatePair{tenant: a.tenant, low: min(a.account, b.account), high: max(a.account, b.account)}, nil
}

// Valid reports whether a pair has an initialized tenant and distinct canonical accounts.
// Valid 报告参与者对是否具有已初始化的租户及两个不同的规范账户。
func (p PrivatePair) Valid() bool {
	return p.tenant.String() != "" && p.low != "" && p.low < p.high
}

// Tenant returns the pair's tenant, or a zero ID for an uninitialized pair.
// Tenant 返回参与者对的租户；未初始化时返回零值标识。
func (p PrivatePair) Tenant() TenantID { return p.tenant }

// Participants returns the two identities in their canonical byte order.
// Participants 按规范字节顺序返回双方身份。
func (p PrivatePair) Participants() (first, second PrivateParticipant) {
	return PrivateParticipant{tenant: p.tenant, account: p.low}, PrivateParticipant{tenant: p.tenant, account: p.high}
}

// Other returns the counterpart only if the input is an exact member of this pair.
// Other 仅在输入确为该参与者对的一方时返回另一方。
// This is a structural identity check, never a permission test.
// 这是结构化身份核对，不是权限检查。
func (p PrivatePair) Other(actor PrivateParticipant) (PrivateParticipant, bool) {
	if !p.Valid() || actor.tenant != p.tenant {
		return PrivateParticipant{}, false
	}
	first, second := p.Participants()
	switch actor {
	case first:
		return second, true
	case second:
		return first, true
	default:
		return PrivateParticipant{}, false
	}
}
