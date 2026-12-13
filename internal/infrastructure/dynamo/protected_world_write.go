package dynamo

import (
	"context"
	"encoding/hex"
	"errors"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const (
	protectedWorldMessageSchema = "nexvox-protected-world-message-v1"
	protectedWorldOutboxSchema  = "nexvox-protected-world-outbox-v1"
)

func protectedWorldAddresses(tenant channel.TenantID, id message.ID) (messagePK, outboxPK string) {
	prefix := "TENANT#" + tenant.String()
	return prefix + "#PROTECTED-MESSAGE#" + id.String(), prefix + "#PROTECTED-OUTBOX#" + id.String()
}

// ProtectedWorldAppender writes World records under a fenced session on one provider client.
// The caller must enforce the channel's actual send policy; this is not a public runtime.
// ProtectedWorldAppender 通过同一提供方客户端，在会话栅栏下写入世界频道记录。
// 调用者必须执行实际频道发送策略；此适配器不是公开运行时。
type ProtectedWorldAppender struct {
	messages             *Repository
	client               SessionAuthorityClient
	authority            string
	requireRouteGrant    bool
	requireAudienceGrant bool
	replyFrom            time.Time
}

// NewProtectedWorldAppender reuses one client for both caller-approved tables.
// It refuses the legacy writer/history mode; protected intent has its own addresses.
// NewProtectedWorldAppender 对调用方获准的两张表使用同一客户端。
// 受保护意图使用单独地址；此适配器拒绝旧版写入及历史模式。
func NewProtectedWorldAppender(messages *Repository, authorityTable string) (*ProtectedWorldAppender, error) {
	if messages == nil || messages.writeFence != nil || !validSessionAuthorityTable(authorityTable) || messages.table == authorityTable {
		return nil, ErrInvalid
	}
	client, ok := messages.client.(SessionAuthorityClient)
	if !ok || client == nil {
		return nil, ErrInvalid
	}
	return &ProtectedWorldAppender{messages: messages, client: client, authority: authorityTable}, nil
}

// NewRouteFencedProtectedWorldAppender additionally requires a current explicit World send grant.
// NewRouteFencedProtectedWorldAppender 额外要求当前有效且明确的世界频道发送授权。
func NewRouteFencedProtectedWorldAppender(messages *Repository, authorityTable string) (*ProtectedWorldAppender, error) {
	w, err := NewProtectedWorldAppender(messages, authorityTable)
	if err != nil {
		return nil, err
	}
	w.requireRouteGrant = true
	return w, nil
}

// NewAudienceFencedProtectedWorldAppender also binds acceptance to the exact viewer audience.
// NewAudienceFencedProtectedWorldAppender 还使消息接收事务绑定确切的接收方受众。
func NewAudienceFencedProtectedWorldAppender(messages *Repository, authorityTable string) (*ProtectedWorldAppender, error) {
	w, err := NewRouteFencedProtectedWorldAppender(messages, authorityTable)
	if err != nil {
		return nil, err
	}
	w.requireAudienceGrant = true
	return w, nil
}

// NewReplyEnabledProtectedWorldAppender confines replies to retained history in the owned audience profile.
// NewReplyEnabledProtectedWorldAppender 将回复限制在自有受众配置的保留历史中。
func NewReplyEnabledProtectedWorldAppender(messages *Repository, authorityTable string, from time.Time) (*ProtectedWorldAppender, error) {
	now := time.Now()
	if from.IsZero() || !from.Before(now) || now.Sub(from) > time.Hour {
		return nil, ErrInvalid
	}
	w, err := NewAudienceFencedProtectedWorldAppender(messages, authorityTable)
	if err != nil {
		return nil, err
	}
	w.replyFrom = from.UTC()
	return w, nil
}

// Append requires a sealed World session, not caller-selected identity or account.
// Append 要求密封的世界会话，不接收调用方选定的身份或账户。
func (a *ProtectedWorldAppender) Append(ctx context.Context, proof identity.WorldSendSession, route channel.WorldChannelKey, key string, envelope message.Envelope) (Receipt, error) {
	if ctx == nil || ctx.Err() != nil {
		return Receipt{}, ErrUnknown
	}
	lookup, issued, deadline, valid := proof.StorageSnapshot()
	digest, tenant, account := lookup.Keys()
	if !valid || digest == (identity.SessionDigest{}) || !protectedActorValid(issued.Actor) || tenant != issued.Actor.Tenant ||
		account != issued.Actor.Account || !route.Valid() || route.Tenant() != tenant || route.World() != issued.Actor.World ||
		!protectedTimesValid(deadline, issued.ExpiresAt) || !time.Now().Before(deadline) {
		return Receipt{}, identity.ErrUnauthenticated
	}
	if envelope.IsReply() && (!a.requireAudienceGrant || a.replyFrom.IsZero()) {
		return Receipt{}, identity.ErrUnauthenticated
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	write := &protectedWorldWrite{
		authority: a.authority, client: a.client, digest: digest, issued: issued, deadline: deadline,
	}
	if a.requireAudienceGrant {
		bounded, stop := context.WithTimeout(ctx, requestBudget)
		defer stop()
		ctx = bounded
		routeKey := protectedWorldSubscriptionKey(route)
		reads := []types.TransactGetItem{
			{Get: &types.Get{TableName: &a.authority, Key: protectedWorldSendGrantKey(route)}},
			{Get: &types.Get{TableName: &a.authority, Key: routeKey}},
		}
		if envelope.IsReply() {
			reads = append(reads, types.TransactGetItem{Get: &types.Get{TableName: &a.authority, Key: protectedWorldHistoryGrantKey(route)}},
				protectedWorldEvidenceGet(a.messages.table, route, envelope.ReplyTarget()))
		}
		observed, err := a.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: reads}, singleAttempt)
		if err != nil || observed == nil || len(observed.Responses) != len(reads) || ctx.Err() != nil || !time.Now().Before(deadline) {
			return Receipt{}, ErrUnknown
		}
		write.grant, err = readProtectedWorldSendGrant(observed.Responses[0].Item, route)
		if err != nil {
			return Receipt{}, err
		}
		audience, err := readProtectedWorldAudience(observed.Responses[1].Item, route, routeKey)
		if err != nil {
			return Receipt{}, err
		}
		if !audience.Enabled {
			return Receipt{}, identity.ErrUnauthenticated
		}
		write.audience = protectedWorldAudienceFence{route: route, revision: audience.Revision}
		if envelope.IsReply() {
			now := time.Now()
			write.replyFrom = a.replyFrom
			if floor := now.Add(-time.Hour); write.replyFrom.Before(floor) {
				write.replyFrom = floor
			}
			fence, ok := readProtectedWorldEvidenceFence(write.audience, envelope.ReplyTarget(), write.replyFrom, envelope.AcceptedAt(),
				observed.Responses[2].Item, observed.Responses[3].Item)
			if !ok {
				return Receipt{}, identity.ErrUnauthenticated
			}
			write.reply = fence
		}
	} else if a.requireRouteGrant {
		bounded, stop := context.WithTimeout(ctx, requestBudget)
		defer stop()
		ctx = bounded
		grantRow, err := a.client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: &a.authority, Key: protectedWorldSendGrantKey(route), ConsistentRead: aws.Bool(true),
		}, singleAttempt)
		if err != nil || grantRow == nil || ctx.Err() != nil || !time.Now().Before(deadline) {
			return Receipt{}, ErrUnknown
		}
		write.grant, err = readProtectedWorldSendGrant(grantRow.Item, route)
		if err != nil {
			return Receipt{}, err
		}
	}
	return a.messages.append(ctx, route, account.String(), key, envelope, write)
}

type protectedWorldWrite struct {
	authority string
	client    SessionAuthorityClient
	digest    identity.SessionDigest
	issued    identity.IssuedSession
	deadline  time.Time
	grant     protectedWorldSendGrant
	audience  protectedWorldAudienceFence
	reply     protectedWorldEvidenceFence
	replyFrom time.Time
}

func (p *protectedWorldWrite) conditions(messages string) []types.TransactWriteItem {
	conditions := protectedSessionConditions(p.authority, p.digest, p.issued, p.deadline)
	if p.grant.revision != 0 {
		conditions = append(conditions, p.grant.condition(p.authority))
	}
	if p.audience.revision != 0 {
		conditions = append(conditions, p.audience.condition(p.authority))
	}
	if p.reply.history != 0 {
		conditions = append(conditions, p.reply.conditions(p.authority, messages)...)
	}
	return conditions
}

func protectedSessionConditions(table string, digest identity.SessionDigest, record identity.IssuedSession, deadline time.Time) []types.TransactWriteItem {
	issuedNames := map[string]string{
		"#s": "schema", "#t": "tenant", "#a": "account", "#c": "character", "#w": "world",
		"#g": "generation", "#r": "binding_revision", "#i": "issuer", "#u": "audience", "#e": "expires_ns", "#ttl": "ttl",
	}
	bindingNames := map[string]string{
		"#s": "schema", "#t": "tenant", "#a": "account", "#c": "character", "#w": "world",
		"#g": "generation", "#r": "binding_revision", "#v": "valid_ns", "#b": "active",
	}
	actor := record.Actor
	facts := func(schema string) map[string]types.AttributeValue {
		item := protectedActorItem(actor)
		return map[string]types.AttributeValue{
			":s": protectedS(schema), ":t": item["tenant"], ":a": item["account"], ":c": item["character"],
			":w": item["world"], ":g": item["generation"], ":r": item["binding_revision"],
		}
	}
	issued := facts(issuedSchema)
	issued[":i"] = protectedS(record.Issuer.String())
	issued[":u"] = protectedS(record.Audience.String())
	issued[":e"] = protectedInt(record.ExpiresAt.UnixNano())
	issued[":ttl"] = protectedUint(protectedCleanupSecond(record.ExpiresAt))
	binding := facts(bindingSchema)
	binding[":v"] = protectedInt(deadline.UnixNano())
	binding[":b"] = &types.AttributeValueMemberBOOL{Value: true}
	return []types.TransactWriteItem{
		{ConditionCheck: &types.ConditionCheck{
			TableName: &table, Key: protectedSessionKey(digest),
			ConditionExpression:      aws.String("#s = :s AND #t = :t AND #a = :a AND #c = :c AND #w = :w AND #g = :g AND #r = :r AND #i = :i AND #u = :u AND #e = :e AND #ttl = :ttl"),
			ExpressionAttributeNames: issuedNames, ExpressionAttributeValues: issued,
		}},
		{ConditionCheck: &types.ConditionCheck{
			TableName: &table, Key: protectedBindingKey(actor.Tenant, actor.Account),
			ConditionExpression:      aws.String("#s = :s AND #t = :t AND #a = :a AND #c = :c AND #w = :w AND #g = :g AND #r = :r AND #v >= :v AND #b = :b"),
			ExpressionAttributeNames: bindingNames, ExpressionAttributeValues: binding,
		}},
	}
}

func (p *protectedWorldWrite) token(prior string) string {
	a := p.issued.Actor
	if p.grant.revision != 0 {
		prior = hash(prior, protectedWorldSendGrantSchema, "grant-intent-revision-v1", strconv.FormatUint(p.grant.revision, 10))
	}
	if p.audience.revision != 0 {
		prior = hash(prior, "protected-world-audience-intent-v1", strconv.FormatUint(p.audience.revision, 10))
	}
	if p.reply.history != 0 {
		prior = hash(prior, "protected-world-reply-fence-v1", p.reply.accepted, strconv.FormatUint(p.reply.history, 10))
	}
	return hash("protected-world-sender-snapshot-v1", prior, p.authority, hex.EncodeToString(p.digest[:]), a.Character.String(),
		strconv.FormatUint(uint64(a.Generation), 10), strconv.FormatUint(a.Revision, 10), p.issued.Issuer.String(),
		p.issued.Audience.String(), strconv.FormatInt(p.issued.ExpiresAt.UnixNano(), 10),
		strconv.FormatInt(p.deadline.UnixNano(), 10))[:32]
}

func (p *protectedWorldWrite) reconcile(ctx context.Context, table string, route channel.WorldChannelKey, pk, intent, body string, writeErr error) (Receipt, error) {
	grantChecks := 2
	if p.grant.revision != 0 {
		grantChecks++
	}
	if p.audience.revision != 0 {
		grantChecks++
	}
	if p.reply.history != 0 {
		grantChecks += 2
	}
	var canceled *types.TransactionCanceledException
	if errors.As(writeErr, &canceled) {
		for _, reason := range canceled.CancellationReasons[:min(grantChecks, len(canceled.CancellationReasons))] {
			if aws.ToString(reason.Code) == "ConditionalCheckFailed" {
				return Receipt{}, identity.ErrUnauthenticated
			}
		}
	}
	// Confirm the receipt and the current session in the same serialization point.
	// 在同一序列化读取点确认回执及当前会话。
	sessionKey := protectedSessionKey(p.digest)
	bindingKey := protectedBindingKey(p.issued.Actor.Tenant, p.issued.Actor.Account)
	reads := []types.TransactGetItem{
		{Get: &types.Get{TableName: &p.authority, Key: sessionKey}},
		{Get: &types.Get{TableName: &p.authority, Key: bindingKey}},
		{Get: &types.Get{TableName: &table, Key: map[string]types.AttributeValue{"pk": str(pk), "sk": str(receiptSK)}}},
	}
	if p.grant.revision != 0 {
		reads = append(reads, types.TransactGetItem{Get: &types.Get{TableName: &p.authority, Key: protectedWorldSendGrantKey(route)}})
	}
	if p.audience.revision != 0 {
		reads = append(reads, types.TransactGetItem{Get: &types.Get{TableName: &p.authority, Key: protectedWorldSubscriptionKey(route)}})
	}
	if p.reply.history != 0 {
		reads = append(reads, types.TransactGetItem{Get: &types.Get{TableName: &p.authority, Key: protectedWorldHistoryGrantKey(route)}},
			protectedWorldEvidenceGet(table, route, p.reply.original))
	}
	out, err := p.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: reads}, singleAttempt)
	if err != nil || ctx.Err() != nil || out == nil || len(out.Responses) != len(reads) || !time.Now().Before(p.deadline) {
		return Receipt{}, ErrUnknown
	}
	session, se := readIssuedSession(out.Responses[0].Item, sessionKey)
	binding, be := readProtectedBinding(out.Responses[1].Item, bindingKey)
	if se != nil || be != nil {
		if errors.Is(se, identity.ErrNoBinding) || errors.Is(be, identity.ErrNoBinding) {
			return Receipt{}, identity.ErrUnauthenticated
		}
		return Receipt{}, ErrUnknown
	}
	if session != p.issued || binding.Actor != p.issued.Actor || !binding.Active || binding.ValidUntil.Before(p.deadline) {
		return Receipt{}, identity.ErrUnauthenticated
	}
	if p.grant.revision != 0 {
		current, err := readProtectedWorldSendGrant(out.Responses[3].Item, route)
		switch {
		case errors.Is(err, identity.ErrUnauthenticated):
			return Receipt{}, identity.ErrUnauthenticated
		case err != nil:
			return Receipt{}, ErrUnknown
		case current != p.grant:
			return Receipt{}, identity.ErrUnauthenticated
		}
	}
	if p.audience.revision != 0 {
		current, err := readProtectedWorldAudience(out.Responses[4].Item, route, protectedWorldSubscriptionKey(route))
		switch {
		case errors.Is(err, identity.ErrUnauthenticated):
			return Receipt{}, identity.ErrUnauthenticated
		case err != nil:
			return Receipt{}, ErrUnknown
		case !current.Enabled || current.Revision != p.audience.revision:
			return Receipt{}, identity.ErrUnauthenticated
		}
	}
	if p.reply.history != 0 {
		now := time.Now()
		from := p.replyFrom
		if floor := now.Add(-time.Hour); from.Before(floor) {
			from = floor
		}
		fence, ok := readProtectedWorldEvidenceFence(p.audience, p.reply.original, from, now, out.Responses[5].Item, out.Responses[6].Item)
		if !ok || fence != p.reply {
			return Receipt{}, identity.ErrUnauthenticated
		}
	}
	prior := out.Responses[2].Item
	if len(prior) == 0 {
		return Receipt{}, classify(writeErr)
	}
	storedGrant := prior["send_grant_revision"]
	if (p.grant.revision == 0 && storedGrant != nil) || (p.grant.revision != 0 && protectedReadUint(storedGrant) != p.grant.revision) {
		return Receipt{}, identity.ErrUnauthenticated
	}
	storedAudience := prior["audience_revision"]
	if (p.audience.revision == 0 && storedAudience != nil) ||
		(p.audience.revision != 0 && protectedReadUint(storedAudience) != p.audience.revision) {
		return Receipt{}, identity.ErrUnauthenticated
	}
	if p.audience.revision != 0 {
		return replayProtectedAudience(prior, route, pk, intent, body, p.reply.original)
	}
	return replay(prior, route, pk, intent, body)
}
