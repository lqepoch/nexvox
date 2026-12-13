package dynamo

import (
	"context"
	"crypto/rand"
	"errors"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// ProtectedWorldClaim proves one confirmed local handoff, not broker publication or delivery.
// ProtectedWorldClaim 证明一次已确认的本地交接，不证明中间件发布或投递。
type ProtectedWorldClaim struct {
	state *protectedClaimState
}

// A protected claim permit is a confirmed owner fence, not a candidate from storage discovery.
// 受保护认领许可是已确认的所有者栅栏，不是存储发现得到的候选。
type protectedClaimPermit interface {
	bound(context.Context, *ProtectedWorldAppender, channel.WorldChannelKey, string) (context.Context, context.CancelFunc, error)
	condition() types.TransactWriteItem
}

type protectedClaimState struct {
	appender *ProtectedWorldAppender
	intent   ProtectedWorldIntent
	deadline time.Time
	owner    string
	nonce    string
	permit   protectedClaimPermit
	taken    atomic.Bool
}

// ClaimOnce conditionally acquires one exact pending intent with current route and sender fences.
// ClaimOnce 在当前路由和发送者栅栏下有条件地认领一个确切的待处理意图。
// No automatic retry or acknowledgement is provided.
// 不提供自动重试或确认。
func (a *ProtectedWorldAppender) ClaimOnce(ctx context.Context, route channel.WorldChannelKey, id message.ID, owner string) (*ProtectedWorldClaim, error) {
	return a.claim(ctx, route, id, owner, "pending", nil, nil)
}

// RecoverExpiredClaim replaces only an expired reservation that has not acquired a publishing marker.
// RecoverExpiredClaim 仅替换尚未取得发布标记的已过期预留。
// A declined or uncertain broker attempt is not automatically recoverable.
// 已拒绝或结果不明的中间件尝试均不可自动恢复。
func (a *ProtectedWorldAppender) RecoverExpiredClaim(ctx context.Context, route channel.WorldChannelKey, id message.ID, owner string) (*ProtectedWorldClaim, error) {
	return a.claim(ctx, route, id, owner, "claimed", nil, nil)
}

func (a *ProtectedWorldAppender) claim(ctx context.Context, route channel.WorldChannelKey, id message.ID, owner, phase string, permit protectedClaimPermit, wake *ProtectedWorldWake) (*ProtectedWorldClaim, error) {
	if a == nil || ctx == nil || !validID(owner) {
		return nil, ErrInvalid
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	if permit != nil {
		var release context.CancelFunc
		var err error
		ctx, release, err = permit.bound(ctx, a, route, owner)
		if err != nil {
			return nil, err
		}
		defer release()
	}
	deadline, _ := ctx.Deadline()
	intent, prior, err := a.readIntent(ctx, route, id, phase)
	if err != nil {
		return nil, err
	}
	if wake != nil {
		stamp, stampErr := intent.Envelope.AcceptedAt().MarshalText()
		if stampErr != nil || route != wake.Route || id != wake.MessageID || intent.Revision != wake.revision || intent.AudienceRevision != wake.audienceRevision || string(stamp) != wake.accepted {
			return nil, ErrInvalidWorldWake
		}
	}
	observed := time.Now()
	if phase == "claimed" && (prior.until.IsZero() || observed.Before(prior.until)) {
		return nil, ErrNotClaimable
	}
	accepted, err := intent.Envelope.AcceptedAt().MarshalText()
	if err != nil || ctx.Err() != nil || !time.Now().Before(deadline) {
		return nil, ErrUnknown
	}
	msgPK, outboxPK := protectedWorldAddresses(route.Tenant(), id)
	msgNames := map[string]string{
		"#s": "schema", "#t": "tenant", "#w": "world", "#c": "channel",
		"#id": "message_id", "#at": "accepted_at", "#r": "send_grant_revision",
	}
	outboxNames := map[string]string{}
	for k, v := range msgNames {
		outboxNames[k] = v
	}
	outboxNames["#state"], outboxNames["#owner"], outboxNames["#nonce"], outboxNames["#until"] = "state", "claim_owner", "claim_nonce", "claim_until_ns"

	facts := func(schema string) map[string]types.AttributeValue {
		return map[string]types.AttributeValue{
			":s": str(schema), ":t": str(route.Tenant().String()), ":w": str(route.World().String()), ":c": str(route.Channel().String()),
			":id": str(id.String()), ":at": str(string(accepted)), ":r": protectedUint(intent.Revision),
		}
	}
	messageSchema, outboxSchema := protectedWorldMessageSchema, protectedWorldOutboxSchema
	if intent.AudienceRevision != 0 {
		messageSchema, outboxSchema = protectedAudienceMessageSchema, protectedAudienceOutboxSchema
	}
	msgValues, outboxValues := facts(messageSchema), facts(outboxSchema)
	msgNames["#body"], msgValues[":body"] = "body", str(intent.Envelope.Body())
	msgNames["#actor"], msgValues[":actor"] = "account", str(intent.Sender.Account.String())
	msgNames["#char"], msgValues[":char"] = "character", str(intent.Sender.Character.String())
	msgNames["#gen"], msgValues[":gen"] = "generation", protectedUint(uint64(intent.Sender.Generation))
	msgNames["#bind"], msgValues[":bind"] = "binding_revision", protectedUint(intent.Sender.Revision)
	nonce := rand.Text()
	outboxValues[":phase"], outboxValues[":claimed"], outboxValues[":owner"], outboxValues[":nonce"], outboxValues[":until"] =
		str(phase), str("claimed"), str(owner), str(nonce), protectedInt(deadline.UnixNano())
	condition := "#state = :phase AND attribute_not_exists(#owner) AND attribute_not_exists(#nonce) AND attribute_not_exists(#until)"
	if phase == "claimed" {
		condition = "#state = :phase AND #owner = :oldowner AND #nonce = :oldnonce AND #until = :olduntil AND #until <= :observed"
		outboxValues[":oldowner"], outboxValues[":oldnonce"], outboxValues[":olduntil"], outboxValues[":observed"] =
			str(prior.owner), str(prior.nonce), protectedInt(prior.until.UnixNano()), protectedInt(observed.UnixNano())
	}
	exact := "#s = :s AND #t = :t AND #w = :w AND #c = :c AND #id = :id AND #at = :at AND #r = :r"
	if intent.AudienceRevision != 0 {
		msgNames["#audience"], outboxNames["#audience"] = "audience_revision", "audience_revision"
		msgValues[":audience"], outboxValues[":audience"] = protectedUint(intent.AudienceRevision), protectedUint(intent.AudienceRevision)
		exact += " AND #audience = :audience"
	}
	replyCondition := ""
	if intent.AudienceRevision != 0 {
		msgNames["#reply"] = protectedReplyAttribute
		if intent.Envelope.IsReply() {
			msgValues[":reply"] = str(intent.Envelope.ReplyTarget().String())
			replyCondition = " AND #reply = :reply"
		} else {
			replyCondition = " AND attribute_not_exists(#reply)"
		}
	}
	grant := protectedWorldSendGrant{route: route, revision: intent.Revision}
	table := a.messages.table
	key := func(pk, sk string) map[string]types.AttributeValue {
		return map[string]types.AttributeValue{"pk": str(pk), "sk": str(sk)}
	}
	items := []types.TransactWriteItem{
		grant.condition(a.authority),
		protectedClaimSenderCheck(a.authority, intent, deadline),
		{ConditionCheck: &types.ConditionCheck{
			TableName: &table, Key: key(msgPK, messageSK),
			ConditionExpression:      aws.String(exact + " AND #body = :body AND #actor = :actor AND #char = :char AND #gen = :gen AND #bind = :bind" + replyCondition),
			ExpressionAttributeNames: msgNames, ExpressionAttributeValues: msgValues,
		}},
		{Update: &types.Update{
			TableName: &table, Key: key(outboxPK, outboxSK), UpdateExpression: aws.String("SET #state = :claimed, #owner = :owner, #nonce = :nonce, #until = :until"),
			ConditionExpression:      aws.String(exact + " AND " + condition),
			ExpressionAttributeNames: outboxNames, ExpressionAttributeValues: outboxValues,
		}},
	}
	if intent.AudienceRevision != 0 {
		items = append(items, (protectedWorldAudienceFence{route: route, revision: intent.AudienceRevision}).condition(a.authority))
	}
	if permit != nil {
		items = append(items, permit.condition())
	}
	out, err := a.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items}, singleAttempt)
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return nil, ErrUnknown
	}
	if err != nil {
		var canceled *types.TransactionCanceledException
		if errors.As(err, &canceled) {
			for _, reason := range canceled.CancellationReasons {
				if aws.ToString(reason.Code) == "ConditionalCheckFailed" {
					return nil, ErrNotClaimable
				}
			}
		}
		return nil, ErrUnknown
	}
	if out == nil {
		return nil, ErrUnknown
	}
	return &ProtectedWorldClaim{state: &protectedClaimState{appender: a, intent: intent, deadline: deadline, owner: owner, nonce: nonce, permit: permit}}, nil
}

func protectedClaimSenderCheck(authority string, intent ProtectedWorldIntent, deadline time.Time) types.TransactWriteItem {
	binding := protectedActorItem(intent.Sender)
	bindNames := map[string]string{
		"#s": "schema", "#t": "tenant", "#a": "account", "#w": "world", "#c": "character",
		"#g": "generation", "#r": "binding_revision", "#e": "active", "#d": "valid_ns",
	}
	bindValues := map[string]types.AttributeValue{
		":s": str(bindingSchema), ":t": binding["tenant"], ":a": binding["account"], ":w": binding["world"], ":c": binding["character"],
		":g": binding["generation"], ":r": binding["binding_revision"], ":e": &types.AttributeValueMemberBOOL{Value: true}, ":d": protectedInt(deadline.UnixNano()),
	}
	return types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
		TableName: &authority, Key: protectedBindingKey(intent.Sender.Tenant, intent.Sender.Account),
		ConditionExpression:      aws.String("#s = :s AND #t = :t AND #a = :a AND #w = :w AND #c = :c AND #g = :g AND #r = :r AND #e = :e AND #d >= :d"),
		ExpressionAttributeNames: bindNames, ExpressionAttributeValues: bindValues,
	}}
}

// PublishClaim exposes one attempt after a durable marker. A broker confirmation is not a peer acknowledgment.
// PublishClaim 在持久标记之后仅允许一次尝试；中间件确认不是对端确认。
func (a *ProtectedWorldAppender) PublishClaim(ctx context.Context, claim *ProtectedWorldClaim, publish func(context.Context, ProtectedWorldIntent) error) error {
	if ctx == nil || claim == nil || claim.state == nil || claim.state.appender != a || publish == nil {
		return ErrInvalid
	}
	s := claim.state
	ctx, stop := context.WithDeadline(ctx, s.deadline)
	defer stop()
	if ctx.Err() != nil || !time.Now().Before(s.deadline) || !s.taken.CompareAndSwap(false, true) {
		return ErrNotClaimable
	}
	i := s.intent
	marker, err := newProtectedWorldDueMarker(i.Route, i.Envelope.ID(), i.Envelope.AcceptedAt(), i.Revision, i.AudienceRevision)
	if err != nil {
		return err
	}
	grant := protectedWorldSendGrant{route: i.Route, revision: i.Revision}
	mark := a.claimStateChange(s, "claimed", "publishing")
	items := []types.TransactWriteItem{grant.condition(a.authority), protectedClaimSenderCheck(a.authority, i, s.deadline), mark}
	if i.AudienceRevision != 0 {
		items = append(items, (protectedWorldAudienceFence{route: i.Route, revision: i.AudienceRevision}).condition(a.authority))
	}
	if s.permit != nil {
		items = append(items, s.permit.condition())
	}
	begun, err := a.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items}, singleAttempt)
	if err != nil || begun == nil || ctx.Err() != nil || !time.Now().Before(s.deadline) {
		return ErrUnknown
	}
	if publish(ctx, i) != nil || ctx.Err() != nil || !time.Now().Before(s.deadline) {
		return ErrUnknown
	}
	settled, err := a.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
		a.claimStateChange(s, "publishing", "broker-confirmed"),
		settleProtectedWorldDue(a.messages.table, marker),
	}}, singleAttempt)
	if err != nil || settled == nil || ctx.Err() != nil || !time.Now().Before(s.deadline) {
		return ErrUnknown
	}
	return nil
}

func (a *ProtectedWorldAppender) claimStateChange(s *protectedClaimState, old, next string) types.TransactWriteItem {
	i := s.intent
	_, key := protectedWorldAddresses(i.Route.Tenant(), i.Envelope.ID())
	accepted, _ := i.Envelope.AcceptedAt().MarshalText()
	update := &types.Update{
		TableName: &a.messages.table, Key: map[string]types.AttributeValue{"pk": str(key), "sk": str(outboxSK)},
		UpdateExpression:    aws.String("SET #state = :next"),
		ConditionExpression: aws.String("#schema = :s AND #state = :old AND #owner = :owner AND #nonce = :nonce AND #r = :r AND #id = :id AND #t = :t AND #w = :w AND #c = :c AND #at = :at AND #until = :until"),
		ExpressionAttributeNames: map[string]string{
			"#schema": "schema", "#state": "state", "#owner": "claim_owner", "#nonce": "claim_nonce", "#r": "send_grant_revision", "#id": "message_id",
			"#t": "tenant", "#w": "world", "#c": "channel", "#at": "accepted_at", "#until": "claim_until_ns",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":s": str(protectedWorldOutboxSchema), ":old": str(old), ":next": str(next), ":owner": str(s.owner), ":nonce": str(s.nonce),
			":r": protectedUint(i.Revision), ":id": str(i.Envelope.ID().String()),
			":t": str(i.Route.Tenant().String()), ":w": str(i.Route.World().String()), ":c": str(i.Route.Channel().String()), ":at": str(string(accepted)), ":until": protectedInt(s.deadline.UnixNano()),
		},
	}
	if i.AudienceRevision != 0 {
		update.ExpressionAttributeValues[":s"] = str(protectedAudienceOutboxSchema)
		update.ConditionExpression = aws.String(aws.ToString(update.ConditionExpression) + " AND #audience = :audience")
		update.ExpressionAttributeNames["#audience"] = "audience_revision"
		update.ExpressionAttributeValues[":audience"] = protectedUint(i.AudienceRevision)
	}
	return types.TransactWriteItem{Update: update}
}

// DispatchExact serves one trusted known-key owner invocation; it has no scan or implicit retry.
// DispatchExact 处理一次可信所有者的已知键调用，不扫描或隐式重试。
func (a *ProtectedWorldAppender) DispatchExact(ctx context.Context, route channel.WorldChannelKey, id message.ID, owner string, publish worldruntime.ProtectedPublication) error {
	if publish == nil || a == nil || a.requireAudienceGrant {
		return ErrInvalid
	}
	claim, err := a.ClaimOnce(ctx, route, id, owner)
	if err != nil {
		return err
	}
	return a.publishOwned(ctx, claim, publish)
}

// RecoverExact is an explicit owner invocation for a known expired, never-started reservation.
// RecoverExact 是所有者对已知的过期且从未开始发布的预留发起的显式调用。
func (a *ProtectedWorldAppender) RecoverExact(ctx context.Context, route channel.WorldChannelKey, id message.ID, owner string, publish worldruntime.ProtectedPublication) error {
	if publish == nil || a == nil || a.requireAudienceGrant {
		return ErrInvalid
	}
	claim, err := a.RecoverExpiredClaim(ctx, route, id, owner)
	if err != nil {
		return err
	}
	return a.publishOwned(ctx, claim, publish)
}

func (a *ProtectedWorldAppender) publishOwned(ctx context.Context, claim *ProtectedWorldClaim, publish worldruntime.ProtectedPublication) error {
	if a.requireAudienceGrant {
		// The old publication callback cannot carry the immutable audience revision.
		// 旧发布回调无法传递不可变的接收方版本。
		return ErrInvalid
	}
	return a.PublishClaim(ctx, claim, func(ctx context.Context, accepted ProtectedWorldIntent) error {
		return publish(ctx, accepted.Route, accepted.Envelope)
	})
}
