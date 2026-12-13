package dynamo

import (
	"context"
	"sort"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

const privateReadMarkerSchema = "nexvox-private-self-marker-v1"

// AcknowledgeRead advances only the caller's authorized conversation position.
// It is not a delivery receipt, unread count, or permission to identify another viewer.
// AcknowledgeRead 只推进调用方获授权会话中的自身位置。
// 它不是投递回执、未读数量或识别其他查看者的权限。
func (r *AuthoritativePrivateRoute) AcknowledgeRead(ctx context.Context, ref identity.SessionReference, peer privatepolicy.PeerReference, ordinal uint64, id message.ID) error {
	if r == nil || ctx == nil || ordinal == 0 || id.String() == "" {
		return privatemessage.ErrDenied
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	selected, err := r.history.authority.discoverPrivateRoute(ctx, ref, r.history.tenant, peer)
	if err != nil {
		return err
	}
	items, proof, err := r.history.readWindowProof(ctx, ref, selected.scope.Pair, selected.scope.Actor, peer, ordinal, 1, selected.epoch, selected.alias)
	if err != nil || len(items) != 1 || items[0].ID != id || items[0].Ordinal != ordinal || !privateHistoryLive(ctx, proof.request.deadline) {
		return privatemessage.ErrDenied
	}
	return r.history.advancePrivateMarker(ctx, proof, items[0])
}

func privateReadMarkerKey(w privateHistoryWitness) map[string]types.AttributeValue {
	p := w.pointer
	return map[string]types.AttributeValue{
		"pk": str("private-marker#" + hash(p.viewer.Tenant().String(), p.viewer.Account(), p.incarnation.String(), p.locator.String(),
			strconv.FormatUint(w.blocks[0], 10), strconv.FormatUint(w.blocks[1], 10))),
		"sk": str("v1"),
	}
}

func (h *PrivateHistory) advancePrivateMarker(ctx context.Context, proof privateVerifiedHistory, item PrivateHistoryResult) error {
	req, facts, witness := proof.request, proof.facts, proof.mostRecent
	p := witness.pointer
	s := h.authority
	table := s.authorityTable
	until := minPrivateTime(req.deadline, time.Now().Add(time.Second))
	if !privateHistoryLive(ctx, until) {
		return privatemessage.ErrDenied
	}
	conditions := protectedSessionConditions(table, req.digest, req.issued, until)
	if req.locator.String() == "" {
		conditions = append(conditions, facts.peer.conditions(table)...)
	} else {
		// Locator-based marker writes still check both current canonical accounts; the exact reverse locator is fenced below.
		// 定位引用更新标记时仍校验双方当前规范账户；下方还会约束确切反向定位记录。
		conditions = append(conditions, facts.peer.account.condition(table))
	}
	conditions = append(conditions, facts.anchor.conditions(table, facts.viewer)...)
	conditions = append(conditions, facts.blocks.checks(table)...)
	conditions = append(conditions, privateExactCondition(table, privateHistoryGrantKey(req.viewer, req.other), map[string]types.AttributeValue{
		"schema": str(privateHistoryGrantSchema), "tenant": str(req.pair.Tenant().String()), "viewer": str(req.viewer.Account()), "peer": str(req.other.Account()),
		"viewer_incarnation": str(facts.viewer.incarnation.String()), "peer_incarnation": str(facts.peer.account.incarnation.String()),
		"revision": protectedUint(facts.grantRevision), "allowed": &types.AttributeValueMemberBOOL{Value: true},
	}))
	conditions = append(conditions, privateLocatorWrites(h.messages, req.pair, facts.epoch, privateLocator{id: facts.locator}, false)...)
	pointer := p.row(witness.blocks)
	delete(pointer, "pk")
	delete(pointer, "sk")
	conditions = append(conditions, privateExactCondition(h.messages, p.key(), pointer))
	recipient, sender := req.viewer, req.other
	recipientInc, senderInc := facts.viewer.incarnation, facts.peer.account.incarnation
	if p.messageKey == recipientPrivateMessageKey(req.other, p.messageID) {
		recipient, sender = req.other, req.viewer
		recipientInc, senderInc = facts.peer.account.incarnation, facts.viewer.incarnation
	}
	bodyKey := map[string]types.AttributeValue{"pk": str(p.messageKey), "sk": str("MESSAGE")}
	conditions = append(conditions, privateExactCondition(h.messages, bodyKey, map[string]types.AttributeValue{
		"schema": str(privateSendMessageSchema), "tenant": str(req.pair.Tenant().String()), "recipient": str(recipient.Account()), "sender": str(sender.Account()),
		"peer_incarnation": str(recipientInc.String()), "sender_incarnation": str(senderInc.String()), "message_id": str(p.messageID.String()),
		"locator": str(facts.locator.String()), "ordinal": protectedUint(p.ordinal), "body": str(item.Body),
	}))
	marker := privateReadMarkerKey(witness)
	markerFacts := map[string]types.AttributeValue{
		"schema": str(privateReadMarkerSchema), "tenant": str(p.viewer.Tenant().String()), "viewer": str(p.viewer.Account()),
		"viewer_incarnation": str(p.incarnation.String()), "locator": str(p.locator.String()),
		"first_block_revision": protectedUint(witness.blocks[0]), "second_block_revision": protectedUint(witness.blocks[1]),
	}
	exact := privateExactCondition(h.messages, marker, markerFacts).ConditionCheck
	for name, value := range markerFacts {
		marker[name] = value
	}
	marker["ordinal"], marker["message_id"] = protectedUint(p.ordinal), str(p.messageID.String())
	exact.ExpressionAttributeNames["#position"], exact.ExpressionAttributeNames["#message"] = "ordinal", "message_id"
	exact.ExpressionAttributeValues[":position"], exact.ExpressionAttributeValues[":message"] = marker["ordinal"], marker["message_id"]
	txn := append(conditions, types.TransactWriteItem{Put: &types.Put{TableName: &h.messages, Item: marker,
		ConditionExpression: aws.String("attribute_not_exists(pk) OR (" + *exact.ConditionExpression +
			" AND (#position < :position OR (#position = :position AND #message = :message)))"),
		ExpressionAttributeNames: exact.ExpressionAttributeNames, ExpressionAttributeValues: exact.ExpressionAttributeValues,
	}})
	if !privateHistoryLive(ctx, until) {
		return privatemessage.ErrDenied
	}
	out, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: txn}, singleAttempt)
	if !privateHistoryLive(ctx, until) || out == nil && err == nil {
		return privatemessage.ErrUnconfirmed
	}
	if privateSendConditionFailed(err, len(txn)) {
		return privatemessage.ErrDenied
	}
	if err != nil {
		return privatemessage.ErrUnconfirmed
	}
	return nil
}

func privateExactCondition(table string, key, expected map[string]types.AttributeValue) types.TransactWriteItem {
	fields := make([]string, 0, len(expected))
	for field := range expected {
		fields = append(fields, field)
	}
	sort.Strings(fields)
	predicate := ""
	names := make(map[string]string, len(fields))
	values := make(map[string]types.AttributeValue, len(fields))
	for i, field := range fields {
		n, v := "#a"+strconv.Itoa(i), ":v"+strconv.Itoa(i)
		if i != 0 {
			predicate += " AND "
		}
		predicate += n + "=" + v
		names[n], values[v] = field, expected[field]
	}
	return types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
		TableName: &table, Key: key, ConditionExpression: aws.String(predicate),
		ExpressionAttributeNames: names, ExpressionAttributeValues: values,
	}}
}
