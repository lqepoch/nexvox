package dynamo

import (
	"context"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

const protectedReplyAttribute = "reply_to"

func decodeProtectedWorldEnvelope(row map[string]types.AttributeValue, id message.ID, body string, at time.Time, audience uint64) (message.Envelope, error) {
	value, has := row[protectedReplyAttribute]
	if !has {
		return message.NewEnvelope(id, body, at)
	}
	target, ok := value.(*types.AttributeValueMemberS)
	if !ok || target == nil || audience == 0 {
		return message.Envelope{}, ErrCorrupt
	}
	original, err := message.ParseID(target.Value)
	if err != nil {
		return message.Envelope{}, ErrCorrupt
	}
	return message.NewReplyEnvelope(id, body, at, original)
}

type protectedWorldEvidenceFence struct {
	audience protectedWorldAudienceFence
	original message.ID
	accepted string
	history  uint64
}

func protectedWorldMessageKey(tenant channel.TenantID, id message.ID) map[string]types.AttributeValue {
	pk, _ := protectedWorldAddresses(tenant, id)
	return map[string]types.AttributeValue{"pk": str(pk), "sk": str(messageSK)}
}

func protectedWorldEvidenceGet(table string, route channel.WorldChannelKey, id message.ID) types.TransactGetItem {
	return types.TransactGetItem{Get: &types.Get{
		TableName: &table, Key: protectedWorldMessageKey(route.Tenant(), id),
		ProjectionExpression: aws.String("#pk,#sk,#s,#t,#w,#c,#id,#at,#a"),
		ExpressionAttributeNames: map[string]string{
			"#pk": "pk", "#sk": "sk", "#s": "schema", "#t": "tenant", "#w": "world", "#c": "channel",
			"#id": "message_id", "#at": "accepted_at", "#a": "audience_revision",
		},
	}}
}

func readProtectedWorldEvidenceFence(audience protectedWorldAudienceFence, original message.ID, from, until time.Time,
	history, target map[string]types.AttributeValue,
) (protectedWorldEvidenceFence, bool) {
	var empty protectedWorldEvidenceFence
	route := audience.route
	if !route.Valid() || audience.revision == 0 || original == (message.ID{}) || from.IsZero() || !from.Before(until) {
		return empty, false
	}
	revision := protectedWorldHistoryGrantRevision(history, route)
	if revision == 0 || !protectedExactKey(target, protectedWorldMessageKey(route.Tenant(), original)) ||
		getString(target, "schema") != protectedAudienceMessageSchema ||
		getString(target, "tenant") != route.Tenant().String() || getString(target, "world") != route.World().String() ||
		getString(target, "channel") != route.Channel().String() || getString(target, "message_id") != original.String() ||
		protectedReadUint(target["audience_revision"]) != audience.revision {
		return empty, false
	}
	stamp := getString(target, "accepted_at")
	at, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil || at.IsZero() || at.Before(from) || at.After(until) || stamp != at.UTC().Format(time.RFC3339Nano) {
		return empty, false
	}
	return protectedWorldEvidenceFence{audience: audience, original: original, accepted: stamp, history: revision}, true
}

// conditions orders reply acceptance against the exact history grant and original, not a stored quote.
// conditions 使回复接收与确切历史授权及原消息有序，不依赖已存引文。
func (f protectedWorldEvidenceFence) conditions(authority, messages string) []types.TransactWriteItem {
	route := f.audience.route
	historyNames := map[string]string{"#s": "schema", "#t": "tenant", "#w": "world", "#c": "channel", "#r": "revision", "#allow": "allow_history"}
	targetNames := map[string]string{"#s": "schema", "#t": "tenant", "#w": "world", "#c": "channel", "#a": "audience_revision", "#at": "accepted_at", "#id": "message_id"}
	common := func(schema string) map[string]types.AttributeValue {
		return map[string]types.AttributeValue{
			":s": str(schema), ":t": str(route.Tenant().String()), ":w": str(route.World().String()), ":c": str(route.Channel().String()),
		}
	}
	history := common(protectedWorldHistoryGrantSchema)
	history[":r"], history[":allow"] = protectedUint(f.history), &types.AttributeValueMemberBOOL{Value: true}
	target := common(protectedAudienceMessageSchema)
	target[":a"], target[":at"], target[":id"] = protectedUint(f.audience.revision), str(f.accepted), str(f.original.String())
	const exact = "#s = :s AND #t = :t AND #w = :w AND #c = :c"
	return []types.TransactWriteItem{
		{ConditionCheck: &types.ConditionCheck{
			TableName: &authority, Key: protectedWorldHistoryGrantKey(route),
			ConditionExpression:      aws.String(exact + " AND #r = :r AND #allow = :allow"),
			ExpressionAttributeNames: historyNames, ExpressionAttributeValues: history,
		}},
		{ConditionCheck: &types.ConditionCheck{
			TableName: &messages, Key: protectedWorldMessageKey(route.Tenant(), f.original),
			ConditionExpression:      aws.String(exact + " AND #a = :a AND #at = :at AND #id = :id"),
			ExpressionAttributeNames: targetNames, ExpressionAttributeValues: target,
		}},
	}
}

// ReadWorldReplyContext resolves one already-visible reply, never an arbitrary original message.
// ReadWorldReplyContext 仅解析一条已可见回复，不读取任意原消息。
func (a *ProtectedWorldAppender) ReadWorldReplyContext(ctx context.Context, ref identity.SessionReference, route channel.WorldChannelKey, reply message.ID) (message.Envelope, error) {
	var empty message.Envelope
	if a == nil || a.replyFrom.IsZero() || !route.Valid() || reply == (message.ID{}) || ctx == nil || ctx.Err() != nil {
		return empty, history.ErrNotFound
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	view, err := ref.WorldHistoryFence(ctx, route)
	if errors.Is(err, identity.ErrUnauthenticated) {
		return empty, history.ErrNotFound
	}
	if err != nil {
		return empty, history.ErrUnavailable
	}
	lookup, issued, until, sealed := view.StorageSnapshot(route)
	digest, tenant, account := lookup.Keys()
	if !sealed || digest == (identity.SessionDigest{}) || tenant != route.Tenant() ||
		!time.Now().Before(until) || account != issued.Actor.Account {
		return empty, history.ErrNotFound
	}
	ctx, stop = context.WithDeadline(ctx, until)
	defer stop()
	replyGet := protectedWorldEvidenceGet(a.messages.table, route, reply)
	replyGet.Get.ExpressionAttributeNames["#reply"] = protectedReplyAttribute
	replyGet.Get.ProjectionExpression = aws.String(aws.ToString(replyGet.Get.ProjectionExpression) + ",#reply")
	find, err := a.client.GetItem(ctx, &dynamodb.GetItemInput{TableName: replyGet.Get.TableName, Key: replyGet.Get.Key,
		ConsistentRead: aws.Bool(true), ProjectionExpression: replyGet.Get.ProjectionExpression,
		ExpressionAttributeNames: replyGet.Get.ExpressionAttributeNames}, singleAttempt)
	if err != nil || find == nil || ctx.Err() != nil || !time.Now().Before(until) {
		return empty, history.ErrUnavailable
	}
	original, err := message.ParseID(getString(find.Item, protectedReplyAttribute))
	if err != nil || original == reply || !protectedWorldEvidenceMatches(find.Item, route, reply) {
		return empty, history.ErrNotFound
	}
	get := func(key map[string]types.AttributeValue) types.TransactGetItem {
		return types.TransactGetItem{Get: &types.Get{TableName: &a.authority, Key: key}}
	}
	session, binding, audienceKey := protectedSessionKey(digest), protectedBindingKey(tenant, account), protectedWorldSubscriptionKey(route)
	targetGet := protectedWorldEvidenceGet(a.messages.table, route, original)
	targetGet.Get.ExpressionAttributeNames["#body"] = "body"
	targetGet.Get.ProjectionExpression = aws.String(aws.ToString(targetGet.Get.ProjectionExpression) + ",#body")
	reads := []types.TransactGetItem{get(session), get(binding), get(audienceKey), get(protectedWorldHistoryGrantKey(route)), replyGet, targetGet}
	proof, err := a.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: reads}, singleAttempt)
	now := time.Now()
	if err != nil || proof == nil || len(proof.Responses) != len(reads) || ctx.Err() != nil || !now.Before(until) {
		return empty, history.ErrUnavailable
	}
	frame := proof.Responses
	seen, sessionErr := readIssuedSession(frame[0].Item, session)
	bound, bindingErr := readProtectedBinding(frame[1].Item, binding)
	audience, audienceErr := readProtectedWorldAudience(frame[2].Item, route, audienceKey)
	if sessionErr != nil || bindingErr != nil || audienceErr != nil || seen != issued ||
		!bound.Active || bound.Actor != issued.Actor || bound.ValidUntil.Before(until) || !audience.Enabled ||
		getString(frame[4].Item, protectedReplyAttribute) != original.String() {
		return empty, history.ErrNotFound
	}
	fence := protectedWorldAudienceFence{route: route, revision: audience.Revision}
	from := a.replyFrom
	if floor := now.Add(-time.Hour); from.Before(floor) {
		from = floor
	}
	related, relatedOK := readProtectedWorldEvidenceFence(fence, reply, from, now, frame[3].Item, frame[4].Item)
	target, targetOK := readProtectedWorldEvidenceFence(fence, original, from, now, frame[3].Item, frame[5].Item)
	body, bodyOK := frame[5].Item["body"].(*types.AttributeValueMemberS)
	accepted, timestampErr := time.Parse(time.RFC3339Nano, target.accepted)
	replied, repliedErr := time.Parse(time.RFC3339Nano, related.accepted)
	if !relatedOK || !targetOK || timestampErr != nil || repliedErr != nil || accepted.After(replied) ||
		!bodyOK || body == nil || !utf8.ValidString(body.Value) || len(body.Value) > maxBodyBytes ||
		ctx.Err() != nil || !time.Now().Before(until) {
		return empty, history.ErrNotFound
	}
	return message.NewEnvelope(original, body.Value, accepted)
}

func protectedWorldEvidenceMatches(row map[string]types.AttributeValue, route channel.WorldChannelKey, id message.ID) bool {
	return protectedExactKey(row, protectedWorldMessageKey(route.Tenant(), id)) &&
		getString(row, "schema") == protectedAudienceMessageSchema &&
		getString(row, "tenant") == route.Tenant().String() && getString(row, "world") == route.World().String() &&
		getString(row, "channel") == route.Channel().String() && getString(row, "message_id") == id.String()
}
