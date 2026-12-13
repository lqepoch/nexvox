package dynamo

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

// selectInboxLocator only resolves a candidate pair; history authorization must run afterward.
// selectInboxLocator 只解析候选会话，随后仍须检查历史读取权限。
func (h *PrivateHistory) selectInboxLocator(ctx context.Context, ref identity.SessionReference, locator message.ID) (channel.PrivatePair, channel.PrivateParticipant, privatePairEpoch, error) {
	var pair channel.PrivatePair
	var viewer channel.PrivateParticipant
	var epoch privatePairEpoch
	if h == nil || ctx == nil || locator.String() == "" {
		return pair, viewer, epoch, privatemessage.ErrDenied
	}
	proof, err := ref.PrivateDiscoveryFence(ctx)
	if err != nil {
		return pair, viewer, epoch, privatemessage.ErrDenied
	}
	_, issued, deadline, valid := proof.StorageSnapshot()
	if !valid || issued.Actor.Tenant != h.tenant || !privateHistoryLive(ctx, deadline) {
		return pair, viewer, epoch, privatemessage.ErrDenied
	}
	key := privateLocatorKey(h.tenant, locator)
	out, err := h.authority.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &h.messages, Key: key, ConsistentRead: aws.Bool(true),
	}, singleAttempt)
	if err != nil || out == nil || !privateHistoryLive(ctx, deadline) {
		return pair, viewer, epoch, privatemessage.ErrUnconfirmed
	}
	row := out.Item
	first, fe := channel.NewPrivateParticipant(h.tenant, getString(row, "first"))
	second, se := channel.NewPrivateParticipant(h.tenant, getString(row, "second"))
	found, pe := channel.NewPrivatePair(first, second)
	actor, ve := channel.NewPrivateParticipant(h.tenant, issued.Actor.Account.String())
	a, ae := message.ParseID(getString(row, "first_incarnation"))
	b, be := message.ParseID(getString(row, "second_incarnation"))
	witness := privatePairEpoch{first: a, second: b}
	_, member := found.Other(actor)
	if fe != nil || se != nil || pe != nil || ve != nil || ae != nil || be != nil || !member ||
		!confirmPrivateHistoryReverse(found, witness, locator, row) {
		return pair, viewer, epoch, privatemessage.ErrDenied
	}
	return found, actor, witness, nil
}

// exactInboxMarker validates self-only read state inside the same transaction as the released history.
// exactInboxMarker 在返回历史所用的同一事务中验证调用方自身的阅读状态。
func exactInboxMarker(w privateHistoryWitness, row map[string]types.AttributeValue, latest uint64) (uint64, bool) {
	if len(row) == 0 {
		return 0, true
	}
	p := w.pointer
	pos := protectedReadUint(row["ordinal"])
	id, err := message.ParseID(getString(row, "message_id"))
	ok := err == nil && id.String() != "" && pos != 0 && pos <= latest && exactInboxNumber(row["ordinal"], pos) &&
		len(row) == 11 && protectedExactKey(row, privateReadMarkerKey(w)) &&
		getString(row, "schema") == privateReadMarkerSchema && getString(row, "tenant") == p.viewer.Tenant().String() &&
		getString(row, "viewer") == p.viewer.Account() && getString(row, "viewer_incarnation") == p.incarnation.String() &&
		getString(row, "locator") == p.locator.String() && exactInboxNumber(row["first_block_revision"], w.blocks[0]) &&
		exactInboxNumber(row["second_block_revision"], w.blocks[1])
	return pos, ok
}
