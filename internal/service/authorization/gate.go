// Package authorization evaluates server-authoritative policy for world-scoped channels.
// Package authorization 根据服务端权威策略校验世界作用域内的频道访问权限。
package authorization

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

var (
	// ErrDenied means the request does not satisfy an explicit grant.
	// ErrDenied 表示请求不符合任何明确授权。
	ErrDenied = errors.New("channel action denied")

	// ErrUnavailable means the authority could not be checked.
	// ErrUnavailable 表示未能核验权威状态。
	ErrUnavailable = errors.New("channel authority unavailable")
)

// Action identifies an operation checked independently by the gate.
// Action 表示需要由权限关口单独核验的操作。
type Action uint8

const (
	// Subscribe requests live channel access.
	// Subscribe 请求实时频道访问权限。
	Subscribe Action = iota + 1
	// Publish requests permission to send a channel message.
	// Publish 请求发送频道消息的权限。
	Publish
	// History requests stored channel history.
	// History 请求读取已保存的频道历史记录。
	History
	// Presence requests channel presence information.
	// Presence 请求频道在线状态信息。
	Presence
	// Recover requests buffered channel events.
	// Recover 请求恢复已缓冲的频道事件。
	Recover
	// Admin requests administrative channel access.
	// Admin 请求频道管理权限。
	Admin
	// Broadcast requests a system broadcast to the channel.
	// Broadcast 请求向频道发送系统广播。
	Broadcast
	// Report requests separately granted report permission. It is not evidence
	// visibility or authorization for an atomic report commit.
	// Report 请求独立的举报权限，不代表证据可见性或原子举报提交授权。
	Report
)

// Policy is the effective action policy for the verified actor, supplied by the authority.
// It is self-contained: restrictions must name explicit grants, with no duplicates or unknown actions.
// Policy 是由权威来源提供、适用于已验证主体的有效操作策略。
// 策略必须自包含：限制项必须指向明确授权，不允许重复项或未知操作。
type Policy struct {
	Allowed            []Action
	RequiresMembership []Action
}

// Snapshot binds authenticated actor facts and effective policy to the exact requested channel.
// Snapshot 将已认证主体的事实和有效策略绑定到所请求的确切频道。
type Snapshot struct {
	ActorTenant channel.TenantID
	Channel     channel.WorldChannelKey
	Member      bool
	Policy      Policy
}

// Authority resolves trusted actor, membership, and policy facts; it must honor context cancellation.
// Authority 查询可信主体、成员关系及策略状态，并且必须响应上下文取消。
// The actor comes from verified server request context, not transport-supplied grants; returned slices must not be mutated.
// 主体取自服务端已验证的请求上下文，而不是传输层提供的授权；返回的切片不得修改。
// Implementations unable to establish current facts must return an error, not stale grants.
// 实现无法确认当前事实时必须返回错误，不能返回过期授权。
type Authority interface {
	Resolve(ctx context.Context, key channel.WorldChannelKey) (Snapshot, error)
}

// Gate checks all channel actions through one fail-closed service boundary.
// Gate 通过一个默认拒绝的服务边界核验所有频道操作。
type Gate struct {
	source  Authority
	timeout time.Duration
}

// New constructs a gate with a positive maximum authority lookup duration.
// New 使用正数的权威查询时限构造权限关口。
func New(source Authority, timeout time.Duration) (Gate, error) {
	if source == nil || timeout <= 0 {
		return Gate{}, ErrUnavailable
	}
	return Gate{source: source, timeout: timeout}, nil
}

// Check grants only an explicitly allowed action on the exact actor-tenant channel.
// Check 只授予主体所属租户的确切频道上明确允许的操作。
func (g Gate) Check(ctx context.Context, key channel.WorldChannelKey, action Action) error {
	if !key.Valid() || !known(action) {
		return ErrDenied
	}
	if g.source == nil || ctx == nil {
		return ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	facts, err := g.source.Resolve(ctx, key)
	if cause := ctx.Err(); cause != nil {
		return fmt.Errorf("%w: %w", ErrUnavailable, cause)
	}
	if err != nil {
		// Do not surface authority adapter errors that may contain sensitive details.
		// 不对外透出可能包含敏感细节的权威适配器错误。
		return ErrUnavailable
	}
	if facts.ActorTenant != key.Tenant() || facts.Channel != key {
		return ErrDenied
	}
	return checkPolicy(facts.Policy, facts.Member, action)
}

func checkPolicy(policy Policy, member bool, action Action) error {
	allowed, ok := actionSet(policy.Allowed)
	restricted, valid := actionSet(policy.RequiresMembership)
	if !ok || !valid || restricted & ^allowed != 0 {
		return ErrUnavailable
	}
	requested := actionBit(action)
	if allowed&requested == 0 || (restricted&requested != 0 && !member) {
		return ErrDenied
	}
	return nil
}

func known(action Action) bool { return action >= Subscribe && action <= Report }

func actionBit(action Action) uint8 { return 1 << (action - Subscribe) }

func actionSet(actions []Action) (uint8, bool) {
	if len(actions) > int(Report-Subscribe+1) {
		return 0, false
	}
	var set uint8
	for _, action := range actions {
		if !known(action) {
			return 0, false
		}
		bit := actionBit(action)
		if set&bit != 0 {
			return 0, false
		}
		set |= bit
	}
	return set, true
}
