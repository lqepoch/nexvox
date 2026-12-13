package dynamo

import (
	"context"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

// PrivateRouteMember is an independently pinned account lifecycle and peer reference.
// PrivateRouteMember 是独立固定的账户生命周期及对端引用。
type PrivateRouteMember struct {
	Participant channel.PrivateParticipant
	Reference   privatepolicy.PeerReference
	Incarnation message.ID
}

// FixedPrivateRoute selects one immutable pair, not its authorization or a directory lookup service.
// FixedPrivateRoute 选定唯一不可变的配对，不授予权限，也不是目录查询服务。
type FixedPrivateRoute struct {
	sender  *PrivateSend
	history *PrivateHistory
	pair    channel.PrivatePair
	members [2]PrivateRouteMember
	epoch   privatePairEpoch
}

// NewFixedPrivateRoute refuses different backing owners or mutable/ambiguous counterpart selection.
// NewFixedPrivateRoute 拒绝不一致的后端所有者以及可变或含糊的对端选择。
func NewFixedPrivateRoute(sender *PrivateSend, history *PrivateHistory, a, b PrivateRouteMember) (*FixedPrivateRoute, error) {
	pair, err := channel.NewPrivatePair(a.Participant, b.Participant)
	if err != nil || sender == nil || history == nil || sender.authority == nil || sender.authority != history.authority ||
		sender.messages != history.messages || pair.Tenant() != sender.tenant || pair.Tenant() != history.tenant ||
		a.Reference.String() == "" || b.Reference.String() == "" || a.Reference == b.Reference ||
		a.Incarnation.String() == "" || b.Incarnation.String() == "" {
		return nil, privatemessage.ErrInvalid
	}
	return &FixedPrivateRoute{sender: sender, history: history, pair: pair, members: [2]PrivateRouteMember{a, b},
		epoch: privatePairEpochFor(pair, a.Participant, a.Incarnation, b.Incarnation)}, nil
}

func (r *FixedPrivateRoute) scope(ref identity.SessionReference, peer privatepolicy.PeerReference) (privatemessage.Scope, bool) {
	if r == nil {
		return privatemessage.Scope{}, false
	}
	who, ok := ref.Initial()
	if !ok || who.Actor.Tenant != r.pair.Tenant() {
		return privatemessage.Scope{}, false
	}
	for i, member := range r.members {
		other := r.members[1-i]
		if who.Actor.Account.String() == member.Participant.Account() && peer == other.Reference {
			return privatemessage.Scope{Actor: member.Participant, Peer: other.Participant, Pair: r.pair}, true
		}
	}
	return privatemessage.Scope{}, false
}

// Send derives the caller from the sealed session and verifies both lifecycle pins inside the durable path.
// Send 从密封会话派生调用者，并在持久化链路校验双方生命周期绑定。
func (r *FixedPrivateRoute) Send(ctx context.Context, ref identity.SessionReference, peer privatepolicy.PeerReference, retry message.ID, body string) (privatemessage.Receipt, error) {
	scope, ok := r.scope(ref, peer)
	if !ok {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	return r.sender.send(ctx, ref, peer, privatemessage.Request{Scope: scope, RetryKey: retry, Body: body}, r.epoch, privatePeerAlias{})
}

// ReadRecent applies the same immutable selection without inheriting write permission.
// ReadRecent 应用相同的不可变选择，但不继承写入权限。
func (r *FixedPrivateRoute) ReadRecent(ctx context.Context, ref identity.SessionReference, peer privatepolicy.PeerReference, limit int) ([]PrivateHistoryResult, error) {
	scope, ok := r.scope(ref, peer)
	if !ok {
		return nil, privatemessage.ErrDenied
	}
	return r.history.readWindow(ctx, ref, r.pair, scope.Actor, peer, 0, limit, r.epoch, privatePeerAlias{})
}
