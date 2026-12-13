package dynamo

import (
	"context"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// ProtectedWorldIntent holds immutable accepted data and its route grant revision, not a claim.
// ProtectedWorldIntent 持有不可变的已接收数据及路由授权版本，不持有认领资格。
type ProtectedWorldIntent struct {
	Route            channel.WorldChannelKey
	Envelope         message.Envelope
	Sender           identity.ProtectedActor
	Revision         uint64
	AudienceRevision uint64
}

// Pending reads only one exact, still-pending protected intent under the current send grant.
// Pending 在当前发送授权下仅读取一个确切且仍待处理的受保护意图。
// It does not claim, publish, reauthorize the sender, or acknowledge delivery.
// 它不认领、不发布、不重新授权发送者，也不确认投递。
func (a *ProtectedWorldAppender) Pending(ctx context.Context, route channel.WorldChannelKey, id message.ID) (ProtectedWorldIntent, error) {
	intent, _, err := a.readIntent(ctx, route, id, "pending")
	return intent, err
}

type observedProtectedReservation struct {
	owner, nonce string
	until        time.Time
}

func (a *ProtectedWorldAppender) readIntent(ctx context.Context, route channel.WorldChannelKey, id message.ID, phase string) (ProtectedWorldIntent, observedProtectedReservation, error) {
	var empty ProtectedWorldIntent
	var noReservation observedProtectedReservation
	if a == nil || ctx == nil || !a.requireRouteGrant || !route.Valid() || id.String() == "" {
		return empty, noReservation, ErrInvalid
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	deadline, _ := ctx.Deadline()
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return empty, noReservation, ErrUnknown
	}
	msgPK, outboxPK := protectedWorldAddresses(route.Tenant(), id)
	get := func(table, pk, sk string) types.TransactGetItem {
		return types.TransactGetItem{Get: &types.Get{TableName: &table, Key: map[string]types.AttributeValue{"pk": str(pk), "sk": str(sk)}}}
	}
	result, err := a.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
		get(a.messages.table, msgPK, messageSK),
		get(a.messages.table, outboxPK, outboxSK),
		{Get: &types.Get{TableName: &a.authority, Key: protectedWorldSendGrantKey(route)}},
	}}, singleAttempt)
	if err != nil || result == nil || len(result.Responses) != 3 || ctx.Err() != nil || !time.Now().Before(deadline) {
		return empty, noReservation, ErrUnknown
	}
	grant, err := readProtectedWorldSendGrant(result.Responses[2].Item, route)
	if err != nil {
		return empty, noReservation, err
	}
	msg, pending := result.Responses[0].Item, result.Responses[1].Item
	stamp := getString(msg, "accepted_at")
	accepted, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil || accepted.IsZero() {
		return empty, noReservation, ErrNotClaimable
	}
	matches := func(row map[string]types.AttributeValue, pk, sk, schema string) bool {
		return getString(row, "pk") == pk && getString(row, "sk") == sk && getString(row, "schema") == schema &&
			getString(row, "tenant") == route.Tenant().String() && getString(row, "world") == route.World().String() &&
			getString(row, "channel") == route.Channel().String() && getString(row, "message_id") == id.String() &&
			getString(row, "accepted_at") == stamp && protectedReadUint(row["send_grant_revision"]) == grant.revision
	}
	messageSchema, outboxSchema := protectedWorldMessageSchema, protectedWorldOutboxSchema
	if a.requireAudienceGrant {
		messageSchema, outboxSchema = protectedAudienceMessageSchema, protectedAudienceOutboxSchema
	}
	actor, valid := decodeProtectedActor(msg)
	body, bodyType := msg["body"].(*types.AttributeValueMemberS)
	if !valid || !matches(msg, msgPK, messageSK, messageSchema) ||
		!matches(pending, outboxPK, outboxSK, outboxSchema) || getString(pending, "state") != phase ||
		!bodyType || body == nil || len(body.Value) > maxBodyBytes || !utf8.ValidString(body.Value) {
		return empty, noReservation, ErrNotClaimable
	}
	audience := protectedReadUint(msg["audience_revision"])
	if a.requireAudienceGrant {
		if audience == 0 || audience != protectedReadUint(pending["audience_revision"]) {
			return empty, noReservation, ErrNotClaimable
		}
	} else if msg["audience_revision"] != nil || pending["audience_revision"] != nil {
		// Rolling back to an unpinned publisher must not redirect a fenced intent.
		// 回退至未绑定的发布方时，不得重新路由已设栅栏的意图。
		return empty, noReservation, ErrNotClaimable
	}
	envelope, err := decodeProtectedWorldEnvelope(msg, id, body.Value, accepted, audience)
	if err != nil {
		return empty, noReservation, ErrNotClaimable
	}
	var prior observedProtectedReservation
	if phase == "claimed" {
		prior = observedProtectedReservation{getString(pending, "claim_owner"), getString(pending, "claim_nonce"), protectedTime(pending["claim_until_ns"])}
		if !validID(prior.owner) || !validID(prior.nonce) || prior.until.IsZero() {
			return empty, noReservation, ErrNotClaimable
		}
	}
	return ProtectedWorldIntent{Route: route, Envelope: envelope, Sender: actor, Revision: grant.revision, AudienceRevision: audience}, prior, nil
}
