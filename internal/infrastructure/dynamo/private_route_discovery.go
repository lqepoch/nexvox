package dynamo

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

type privateRouteSelection struct {
	scope privatemessage.Scope
	epoch privatePairEpoch
	alias privatePeerAlias
}

// discoverPrivateRoute selects one target, not a permission to send, read, or reveal the pair.
// discoverPrivateRoute 选定一个目标，不授予发送、读取或披露配对的权限。
func (s *SessionAuthority) discoverPrivateRoute(ctx context.Context, ref identity.SessionReference, tenant channel.TenantID, peerRef privatepolicy.PeerReference) (privateRouteSelection, error) {
	var zero privateRouteSelection
	if s == nil || ctx == nil || tenant.String() == "" || peerRef.String() == "" {
		return zero, privatemessage.ErrDenied
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	proof, err := ref.PrivateDiscoveryFence(ctx)
	if err != nil {
		return zero, privatemessage.ErrDenied
	}
	lookup, expected, deadline, sealed := proof.StorageSnapshot()
	digest, owner, account := lookup.Keys()
	if !sealed || owner != tenant || expected.Actor.Tenant != tenant || expected.Actor.Account != account ||
		digest == (identity.SessionDigest{}) || !privateHistoryLive(ctx, deadline) {
		return zero, privatemessage.ErrDenied
	}
	accountScope, err := channel.NewPrivateParticipant(tenant, account.String())
	if err != nil {
		return zero, privatemessage.ErrDenied
	}
	anchorKey := privateSenderAnchorKey(digest)
	initial, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &s.authorityTable, Key: anchorKey, ConsistentRead: aws.Bool(true)}, singleAttempt)
	if err != nil || initial == nil || !privateHistoryLive(ctx, deadline) {
		return zero, privatemessage.ErrDenied
	}
	anchor, err := readPrivateSenderAnchor(digest, expected.Actor, initial.Item)
	if err != nil {
		return zero, privatemessage.ErrDenied
	}
	rowKey := protectedSessionKey(digest)
	bindingKey := protectedBindingKey(tenant, account)
	keys := []map[string]types.AttributeValue{rowKey, bindingKey, anchorKey, privateSenderDirectoryKey(tenant, anchor.tag),
		privatePeerAccountKey(accountScope), privatePeerAliasKey(tenant, peerRef)}
	items := make([]types.TransactGetItem, 0, len(keys))
	for _, key := range keys {
		items = append(items, types.TransactGetItem{Get: &types.Get{TableName: &s.authorityTable, Key: key}})
	}
	out, err := s.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: items}, singleAttempt)
	if err != nil || out == nil || len(out.Responses) != len(keys) || !privateHistoryLive(ctx, deadline) {
		return zero, privatemessage.ErrDenied
	}
	rows := out.Responses
	issued, ie := readIssuedSession(rows[0].Item, rowKey)
	binding, be := readProtectedBinding(rows[1].Item, bindingKey)
	current, ae := readPrivateSenderAnchor(digest, expected.Actor, rows[2].Item)
	_, ce := readPrivateCanonicalAccount(accountScope, anchor.incarnation, rows[4].Item)
	if ie != nil || be != nil || ae != nil || ce != nil || issued != expected || current != anchor ||
		!anchor.currentDirectory(rows[3].Item) || !binding.Active || binding.Actor != expected.Actor || !time.Now().Before(binding.ValidUntil) {
		return zero, privatemessage.ErrDenied
	}
	peer, pe := channel.NewPrivateParticipant(tenant, getString(rows[5].Item, "account"))
	alias, al := readPrivatePeerAlias(peer, peerRef, rows[5].Item)
	pair, pa := channel.NewPrivatePair(accountScope, peer)
	if pe != nil || al != nil || pa != nil || !privateHistoryLive(ctx, deadline) {
		return zero, privatemessage.ErrDenied
	}
	return privateRouteSelection{
		scope: privatemessage.Scope{Actor: accountScope, Peer: peer, Pair: pair},
		epoch: privatePairEpochFor(pair, accountScope, anchor.incarnation, alias.incarnation),
		alias: alias,
	}, nil
}

// AuthoritativePrivateRoute selects a peer from the live private directory.
// It delegates grant checks, conditional acceptance, and body release to the existing owners.
// AuthoritativePrivateRoute 从当前私有目录选定对端。
// 授权核验、条件接收和正文返回由现有各自所有者负责。
type AuthoritativePrivateRoute struct {
	sender  *PrivateSend
	history *PrivateHistory
}

// NewAuthoritativePrivateRoute requires one shared authority, tenant and message store.
// NewAuthoritativePrivateRoute 要求共享的权威方、租户和消息存储。
func NewAuthoritativePrivateRoute(sender *PrivateSend, history *PrivateHistory) (*AuthoritativePrivateRoute, error) {
	if sender == nil || history == nil || sender.authority == nil || sender.authority != history.authority ||
		sender.messages != history.messages || sender.tenant != history.tenant {
		return nil, privatemessage.ErrInvalid
	}
	return &AuthoritativePrivateRoute{sender: sender, history: history}, nil
}

// Send keeps the originally selected alias revision through durable acceptance.
// Send 在持久接收过程中保留最初所选的别名版本。
func (r *AuthoritativePrivateRoute) Send(ctx context.Context, ref identity.SessionReference, peer privatepolicy.PeerReference, retry message.ID, body string) (privatemessage.Receipt, error) {
	if r == nil || ctx == nil {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	selected, err := r.sender.authority.discoverPrivateRoute(ctx, ref, r.sender.tenant, peer)
	if err != nil {
		return privatemessage.Receipt{}, err
	}
	return r.sender.send(ctx, ref, peer, privatemessage.Request{Scope: selected.scope, RetryKey: retry, Body: body}, selected.epoch, selected.alias)
}

// ReadRecent independently checks current history authorization; it does not inherit send permission.
// ReadRecent 独立核验当前历史记录权限，不继承发送权限。
func (r *AuthoritativePrivateRoute) ReadRecent(ctx context.Context, ref identity.SessionReference, peer privatepolicy.PeerReference, limit int) ([]PrivateHistoryResult, error) {
	if r == nil || ctx == nil || limit < 1 || limit > privatemessage.MaxRecent {
		return nil, privatemessage.ErrDenied
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	selected, err := r.history.authority.discoverPrivateRoute(ctx, ref, r.history.tenant, peer)
	if err != nil {
		return nil, err
	}
	return r.history.readWindow(ctx, ref, selected.scope.Pair, selected.scope.Actor, peer, 0, limit, selected.epoch, selected.alias)
}
