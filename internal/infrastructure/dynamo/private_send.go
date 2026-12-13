package dynamo

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"math"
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

const (
	privateSendWriterSchema  = "nexvox-private-send-writer-v2"
	privateSendGrantSchema   = "nexvox-private-send-grant-v2"
	privateSendMessageSchema = "nexvox-private-message-v2"
	privateSendReceiptSchema = "nexvox-private-accepted-v1"
	privateSendIntentSchema  = "nexvox-private-intent-v1"
)

// PrivateSend accepts owned durable private messages but does not expose routing or delivery.
// PrivateSend 接收持久私信，不公开路由或投递。
type PrivateSend struct {
	authority       *SessionAuthority
	messages        string
	tenant          channel.TenantID
	writer          message.ID
	epoch           uint64
	inboxProjection bool
}

// NewPrivateSend binds an independently provisioned authority and separate message table.
// NewPrivateSend 绑定独立配置的权威数据表及单独的消息表。
func NewPrivateSend(authority *SessionAuthority, messages string, tenant channel.TenantID, writer message.ID, epoch uint64) (*PrivateSend, error) {
	if authority == nil || authority.client == nil || messages == authority.authorityTable || !validTable(messages) || tenant.String() == "" || writer.String() == "" || epoch == 0 {
		return nil, privatemessage.ErrInvalid
	}
	return &PrivateSend{authority: authority, messages: messages, tenant: tenant, writer: writer, epoch: epoch}, nil
}

// Send freshly checks the caller's sealed reference and an independently resolved recipient.
// Send 对调用者的密封会话引用及独立解析的接收者执行实时核验。
func (s *PrivateSend) Send(ctx context.Context, reference identity.SessionReference, peerRef privatepolicy.PeerReference, req privatemessage.Request) (privatemessage.Receipt, error) {
	return s.send(ctx, reference, peerRef, req, privatePairEpoch{}, privatePeerAlias{})
}

func (s *PrivateSend) send(ctx context.Context, reference identity.SessionReference, peerRef privatepolicy.PeerReference, req privatemessage.Request, expected privatePairEpoch, expectedAlias privatePeerAlias) (privatemessage.Receipt, error) {
	if s == nil || s.authority == nil || ctx == nil {
		return privatemessage.Receipt{}, privatemessage.ErrInvalid
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	scope := req.Scope
	proof, err := reference.PrivatePairFence(ctx, scope.Pair)
	if err != nil {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	lookup, issued, deadline, ok := proof.StorageSnapshot(scope.Pair, scope.Actor)
	digest, tenant, sender := lookup.Keys()
	if !ok || digest == (identity.SessionDigest{}) || sender.String() != scope.Actor.Account() ||
		tenant != scope.Pair.Tenant() || tenant != s.tenant || issued.Actor.Tenant != tenant || issued.Actor.Account != sender {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	if peerRef.String() == "" {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	get := func(key map[string]types.AttributeValue) types.TransactGetItem {
		return types.TransactGetItem{Get: &types.Get{TableName: &s.authority.authorityTable, Key: key}}
	}
	discovery, err := s.authority.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
		get(privatePeerAliasKey(tenant, peerRef)), get(privateSenderAnchorKey(digest)),
	}}, singleAttempt)
	if err != nil || discovery == nil || len(discovery.Responses) != 2 || ctx.Err() != nil {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	discovered, err := readPrivatePeerAlias(scope.Peer, peerRef, discovery.Responses[0].Item)
	if err != nil || expectedAlias != (privatePeerAlias{}) && discovered != expectedAlias {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	anchor, err := readPrivateSenderAnchor(digest, issued.Actor, discovery.Responses[1].Item)
	if err != nil {
		return privatemessage.Receipt{}, err
	}
	if expected != (privatePairEpoch{}) && expected != privatePairEpochFor(scope.Pair, scope.Actor, anchor.incarnation, discovered.incarnation) {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	id, err := message.ParseID("pm-" + rand.Text())
	if err != nil {
		return privatemessage.Receipt{}, privatemessage.ErrUnconfirmed
	}
	attempt := &privateSendAttempt{owner: s, req: req, digest: digest, issued: issued, deadline: deadline, id: id, discovered: discovered, anchor: anchor}
	service, err := privatemessage.New(attempt, attempt, time.Now, requestBudget)
	if err != nil {
		return privatemessage.Receipt{}, err
	}
	return service.Send(ctx, req)
}

type privateSendAttempt struct {
	pairEpoch     privatePairEpoch
	anchor        privateSenderAnchor
	senderAccount privateCanonicalAccount
	owner         *PrivateSend
	req           privatemessage.Request
	digest        identity.SessionDigest
	issued        identity.IssuedSession
	deadline      time.Time
	id            message.ID
	grant         privatemessage.Grant
	peer          privatePeerAccount
	discovered    privatePeerAlias
	direction     uint64
	blocks        privateBlockFence
	locator       privateLocator
}

func privateSendGrantKey(scope privatemessage.Scope) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": str("private-send-grant#" + hash(scope.Actor.Tenant().String(), scope.Actor.Account(), scope.Peer.Account())),
		"sk": str("v2"),
	}
}

func privateSendWriterKey(tenant channel.TenantID, owner message.ID) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": str("private-writer#" + hash(tenant.String(), owner.String())), "sk": str("v2")}
}

func (a *privateSendAttempt) CheckSend(ctx context.Context, scope privatemessage.Scope) (privatemessage.Grant, error) {
	start := time.Now()
	if scope != a.req.Scope || ctx.Err() != nil || !start.Before(a.deadline) {
		return privatemessage.Grant{}, privatemessage.ErrDenied
	}
	s := a.owner.authority
	peerKey := privatePeerAccountKey(scope.Peer)
	aliasKey := privatePeerAliasKey(scope.Peer.Tenant(), a.discovered.reference)
	key := privateSendGrantKey(scope)
	callerSession := protectedSessionKey(a.digest)
	callerBinding := protectedBindingKey(a.issued.Actor.Tenant, a.issued.Actor.Account)
	first, second := scope.Pair.Participants()
	writerKey := privateSendWriterKey(a.owner.tenant, a.owner.writer)
	get := func(k map[string]types.AttributeValue) types.TransactGetItem {
		return types.TransactGetItem{Get: &types.Get{TableName: &s.authorityTable, Key: k}}
	}
	read, err := s.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
		get(callerSession), get(callerBinding), get(peerKey), get(key),
		get(privateBlockKey(first, second)), get(privateBlockKey(second, first)), get(writerKey),
		{Get: &types.Get{TableName: &a.owner.messages, Key: privateForwardKey(scope.Pair)}}, get(aliasKey),
		get(privateSenderAnchorKey(a.digest)), get(privateSenderDirectoryKey(scope.Pair.Tenant(), a.anchor.tag)), get(privatePeerAccountKey(scope.Actor)),
	}}, singleAttempt)
	if err != nil || read == nil || ctx.Err() != nil || len(read.Responses) != 12 {
		return privatemessage.Grant{}, privatemessage.ErrDenied
	}
	current, se := readIssuedSession(read.Responses[0].Item, callerSession)
	caller, ce := readProtectedBinding(read.Responses[1].Item, callerBinding)
	confirmedAlias, ae := readPrivatePeerAlias(scope.Peer, a.discovered.reference, read.Responses[8].Item)
	peer, pe := readPrivatePeerAccount(confirmedAlias, read.Responses[2].Item)
	confirmedAnchor, an := readPrivateSenderAnchor(a.digest, a.issued.Actor, read.Responses[9].Item)
	senderAccount, ac := readPrivateCanonicalAccount(scope.Actor, a.anchor.incarnation, read.Responses[11].Item)
	if an != nil || ac != nil || confirmedAnchor != a.anchor || !a.anchor.currentDirectory(read.Responses[10].Item) {
		return privatemessage.Grant{}, privatemessage.ErrDenied
	}
	now := time.Now()
	if se != nil || ce != nil || ae != nil || pe != nil || confirmedAlias != a.discovered || now.Before(start) || current != a.issued ||
		!caller.Active || caller.Actor != current.Actor || !now.Before(caller.ValidUntil) {
		return privatemessage.Grant{}, privatemessage.ErrDenied
	}
	control := read.Responses[6].Item
	enabled, enabledOK := control["enabled"].(*types.AttributeValueMemberBOOL)
	if len(control) != 7 || !protectedExactKey(control, writerKey) || getString(control, "schema") != privateSendWriterSchema ||
		getString(control, "tenant") != a.owner.tenant.String() || getString(control, "writer") != a.owner.writer.String() ||
		protectedReadUint(control["epoch"]) != a.owner.epoch || !enabledOK || enabled == nil || !enabled.Value {
		return privatemessage.Grant{}, privatemessage.ErrDenied
	}
	item := read.Responses[3].Item
	version := protectedReadUint(item["revision"])
	allowed, allowedOK := item["allowed"].(*types.AttributeValueMemberBOOL)
	if len(item) != 10 || !protectedExactKey(item, key) || getString(item, "schema") != privateSendGrantSchema ||
		getString(item, "tenant") != scope.Pair.Tenant().String() || getString(item, "sender") != scope.Actor.Account() ||
		getString(item, "recipient") != scope.Peer.Account() || getString(item, "sender_incarnation") != senderAccount.incarnation.String() ||
		getString(item, "recipient_incarnation") != peer.account.incarnation.String() || version == 0 || !allowedOK || allowed == nil || !allowed.Value {
		return privatemessage.Grant{}, privatemessage.ErrDenied
	}
	blocks, err := decodePrivateBlockFence(scope.Pair, read.Responses[4:6])
	if err != nil {
		return privatemessage.Grant{}, privatemessage.ErrDenied
	}
	epoch := privatePairEpochFor(scope.Pair, scope.Actor, a.anchor.incarnation, confirmedAlias.incarnation)
	locator, err := readPrivateLocator(scope.Pair, epoch, read.Responses[7].Item)
	if err != nil {
		return privatemessage.Grant{}, err
	}
	until := minPrivateTime(a.deadline, caller.ValidUntil, start.Add(time.Second))
	if ctx.Err() != nil || !time.Now().Before(until) {
		return privatemessage.Grant{}, privatemessage.ErrDenied
	}
	a.peer, a.direction, a.blocks, a.locator, a.senderAccount, a.pairEpoch = peer, version, blocks, locator, senderAccount, epoch
	a.grant = privatemessage.Grant{Scope: scope, Allowed: true, ObservedAt: start, ValidUntil: until, Fence: a.id}
	return a.grant, nil
}

func minPrivateTime(first time.Time, rest ...time.Time) time.Time {
	for _, next := range rest {
		if next.Before(first) {
			first = next
		}
	}
	return first
}

func (a *privateSendAttempt) conditions() []types.TransactWriteItem {
	table := a.owner.authority.authorityTable
	out := protectedSessionConditions(table, a.digest, a.issued, a.grant.ValidUntil)
	out = append(out, a.peer.conditions(table)...)
	out = append(out, a.anchor.conditions(table, a.senderAccount)...)
	scope := a.req.Scope
	out = append(out, types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
		TableName: &table, Key: privateSendGrantKey(scope),
		ConditionExpression: aws.String("#s=:s AND #t=:t AND #a=:a AND #p=:p AND #ai=:ai AND #pi=:pi AND #r=:r AND #b=:yes"),
		ExpressionAttributeNames: map[string]string{"#s": "schema", "#t": "tenant", "#a": "sender", "#p": "recipient",
			"#ai": "sender_incarnation", "#pi": "recipient_incarnation", "#r": "revision", "#b": "allowed"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":s": str(privateSendGrantSchema), ":t": str(scope.Pair.Tenant().String()),
			":a": str(scope.Actor.Account()), ":p": str(scope.Peer.Account()), ":ai": str(a.senderAccount.incarnation.String()),
			":pi": str(a.peer.account.incarnation.String()), ":r": protectedUint(a.direction), ":yes": &types.AttributeValueMemberBOOL{Value: true}},
	}})
	out = append(out, types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
		TableName: &table, Key: privateSendWriterKey(a.owner.tenant, a.owner.writer),
		ConditionExpression:      aws.String("#s=:s AND #t=:t AND #w=:w AND #e=:e AND #b=:yes"),
		ExpressionAttributeNames: map[string]string{"#s": "schema", "#t": "tenant", "#w": "writer", "#e": "epoch", "#b": "enabled"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":s": str(privateSendWriterSchema), ":t": str(a.owner.tenant.String()),
			":w": str(a.owner.writer.String()), ":e": protectedUint(a.owner.epoch), ":yes": &types.AttributeValueMemberBOOL{Value: true}},
	}})
	return append(out, a.blocks.checks(table)...)
}

func recipientPrivateMessageKey(recipient channel.PrivateParticipant, id message.ID) string {
	return "private-recipient-message#" + hash(recipient.Tenant().String(), recipient.Account(), id.String())
}

func (a *privateSendAttempt) AppendPrivate(ctx context.Context, record privatemessage.Record) (privatemessage.Receipt, error) {
	if record.Request != a.req || record.Grant != a.grant || !a.grant.Allowed || ctx.Err() != nil || !time.Now().Before(a.grant.ValidUntil) {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	s := a.owner.authority
	table := a.owner.messages
	scope := a.req.Scope
	key := "TENANT#" + scope.Pair.Tenant().String() + "#PRIVATE-SEND#" + hex.EncodeToString(record.Key[:])
	content := hex.EncodeToString(record.ContentHash[:])
	if a.locator.ordinal == math.MaxUint64 {
		return privatemessage.Receipt{}, privatemessage.ErrUnconfirmed
	}
	ordinal := a.locator.ordinal + 1
	row := func(pk, sk, schema string) map[string]types.AttributeValue {
		return map[string]types.AttributeValue{"pk": str(pk), "sk": str(sk), "schema": str(schema),
			"tenant": str(scope.Pair.Tenant().String()), "sender": str(scope.Actor.Account()), "recipient": str(scope.Peer.Account()),
			"message_id": str(a.id.String()), "content_hash": str(content), "accepted_at": str(a.grant.ObservedAt.UTC().Format(time.RFC3339Nano)),
			"locator": str(a.locator.id.String()), "ordinal": protectedUint(ordinal), "sender_incarnation": str(a.anchor.incarnation.String()), "peer_incarnation": str(a.peer.alias.incarnation.String())}
	}
	receipt := row(key, "ACCEPTED", privateSendReceiptSchema)
	messageRow := row(recipientPrivateMessageKey(scope.Peer, a.id), "MESSAGE", privateSendMessageSchema)
	messageRow["body"] = str(a.req.Body)
	intentKey := "TENANT#" + scope.Pair.Tenant().String() + "#PRIVATE-INTENT#" + a.id.String()
	intent := row(intentKey, "PENDING", privateSendIntentSchema)
	intent["receipt_key"] = str(key)
	// Persist the checked authorization versions for a future independently authorized dispatcher.
	// 持久保存已核验的授权版本，供未来独立授权的投递器使用。
	intent["sender_generation"], intent["sender_binding_revision"] = protectedUint(uint64(a.issued.Actor.Generation)), protectedUint(a.issued.Actor.Revision)
	intent["sender_directory_revision"], intent["sender_account_revision"] = protectedUint(a.anchor.revision), protectedUint(a.senderAccount.revision)
	intent["recipient_incarnation"], intent["recipient_account_revision"] = str(a.peer.alias.incarnation.String()), protectedUint(a.peer.account.revision)
	intent["recipient_alias_revision"] = protectedUint(a.peer.alias.revision)
	intent["send_grant_revision"], intent["writer_epoch"] = protectedUint(a.direction), protectedUint(a.owner.epoch)
	intent["first_block_revision"], intent["second_block_revision"] = protectedUint(a.blocks.directions[0].revision), protectedUint(a.blocks.directions[1].revision)
	conditions := a.conditions()
	if len(conditions) != 11 || a.locator.id.String() == "" {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	write := append(conditions, privateLocatorWrites(table, scope.Pair, a.pairEpoch, a.locator, true)...)
	write = append(write, privateSendCreate(table, messageRow), privateSendCreate(table, receipt), privateSendCreate(table, intent))
	visibility := [2]uint64{a.blocks.directions[0].revision, a.blocks.directions[1].revision}
	for _, access := range a.privateHistoryViews(ordinal, a.id, a.locator.id) {
		write = append(write, privateSendCreate(table, access.row(visibility)))
	}
	if a.owner.inboxProjection {
		view := inboxProjection{viewer: scope.Actor, peer: scope.Peer, viewerInc: a.anchor.incarnation,
			peerInc: a.peer.alias.incarnation, locator: a.locator.id, ordinal: ordinal, blocks: visibility,
			acceptedAt: a.grant.ObservedAt.UTC()}
		if !view.valid() {
			return privatemessage.Receipt{}, privatemessage.ErrUnconfirmed
		}
		write = append(write, inboxProjectionWrite(table, view, false))
		view.viewer, view.peer, view.viewerInc, view.peerInc = view.peer, view.viewer, view.peerInc, view.viewerInc
		write = append(write, inboxProjectionWrite(table, view, true))
	}
	out, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: write}, singleAttempt)
	if ctx.Err() != nil || !time.Now().Before(a.grant.ValidUntil) {
		return privatemessage.Receipt{}, privatemessage.ErrUnconfirmed
	}
	if err == nil && out != nil {
		return privatemessage.Receipt{Key: record.Key, ContentHash: record.ContentHash, ID: a.id}, nil
	}
	if privateSendConditionFailed(err, len(conditions)) {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	return a.reconcile(ctx, record, key, content, conditions)
}

func privateSendCreate(table string, item map[string]types.AttributeValue) types.TransactWriteItem {
	return types.TransactWriteItem{Put: &types.Put{TableName: &table, Item: item, ConditionExpression: aws.String("attribute_not_exists(pk)")}}
}

func privateSendConditionFailed(err error, conditions int) bool {
	var canceled *types.TransactionCanceledException
	if !errors.As(err, &canceled) {
		return false
	}
	for _, reason := range canceled.CancellationReasons[:min(conditions, len(canceled.CancellationReasons))] {
		if aws.ToString(reason.Code) == "ConditionalCheckFailed" {
			return true
		}
	}
	return false
}

func (a *privateSendAttempt) reconcile(ctx context.Context, record privatemessage.Record, key, content string, conditions []types.TransactWriteItem) (privatemessage.Receipt, error) {
	table := a.owner.messages
	client := a.owner.authority.client
	k := map[string]types.AttributeValue{"pk": str(key), "sk": str("ACCEPTED")}
	prior, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, Key: k, ConsistentRead: aws.Bool(true)}, singleAttempt)
	if err != nil || prior == nil || ctx.Err() != nil || !time.Now().Before(a.grant.ValidUntil) {
		return privatemessage.Receipt{}, privatemessage.ErrUnconfirmed
	}
	p := prior.Item
	id, err := message.ParseID(getString(p, "message_id"))
	scope := a.req.Scope
	digest := getString(p, "content_hash")
	stamp := getString(p, "accepted_at")
	accepted, stampErr := time.Parse(time.RFC3339Nano, stamp)
	digestBytes, digestErr := hex.DecodeString(digest)
	locatorID, locatorErr := message.ParseID(getString(p, "locator"))
	if err != nil || stampErr != nil || accepted.IsZero() || digestErr != nil || len(digestBytes) != 32 ||
		locatorErr != nil || protectedReadUint(p["ordinal"]) == 0 || len(p) != 13 ||
		!protectedExactKey(p, k) || getString(p, "schema") != privateSendReceiptSchema ||
		getString(p, "tenant") != scope.Pair.Tenant().String() || getString(p, "sender") != scope.Actor.Account() ||
		getString(p, "recipient") != scope.Peer.Account() ||
		getString(p, "sender_incarnation") != a.anchor.incarnation.String() || getString(p, "peer_incarnation") != a.peer.alias.incarnation.String() {
		return privatemessage.Receipt{}, privatemessage.ErrUnconfirmed
	}
	// Recheck current permission together with the exact prior immutable receipt and intent.
	// 在核验原有不可变回执及意图的同时，重新核验当前权限。
	baseNames := map[string]string{"#s": "schema", "#t": "tenant", "#a": "sender", "#p": "recipient", "#i": "message_id", "#h": "content_hash", "#time": "accepted_at", "#l": "locator", "#ord": "ordinal", "#si": "sender_incarnation", "#pi": "peer_incarnation"}
	values := func(schema string) map[string]types.AttributeValue {
		return map[string]types.AttributeValue{":s": str(schema), ":t": p["tenant"], ":a": p["sender"], ":p": p["recipient"],
			":i": p["message_id"], ":h": p["content_hash"], ":time": p["accepted_at"], ":l": p["locator"], ":ord": p["ordinal"], ":si": p["sender_incarnation"], ":pi": p["peer_incarnation"]}
	}
	const match = "#s=:s AND #t=:t AND #a=:a AND #p=:p AND #i=:i AND #h=:h AND #time=:time AND #l=:l AND #ord=:ord AND #si=:si AND #pi=:pi"
	messageValues := values(privateSendMessageSchema)
	messageNames := make(map[string]string, len(baseNames)+1)
	for k, v := range baseNames {
		messageNames[k] = v
	}
	messageMatch := match
	if digest == content {
		messageNames["#body"] = "body"
		messageValues[":body"] = str(a.req.Body)
		messageMatch += " AND #body=:body"
	}
	intentValues := values(privateSendIntentSchema)
	intentValues[":receipt"] = str(key)
	intentNames := make(map[string]string, len(baseNames)+1)
	for k, v := range baseNames {
		intentNames[k] = v
	}
	intentNames["#receipt"] = "receipt_key"
	intentKey := "TENANT#" + scope.Pair.Tenant().String() + "#PRIVATE-INTENT#" + id.String()
	verify := append(conditions, privateLocatorWrites(table, scope.Pair, a.pairEpoch, privateLocator{id: locatorID}, false)...)
	verify = append(verify,
		types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
			TableName: &table, Key: k, ConditionExpression: aws.String(match), ExpressionAttributeNames: baseNames, ExpressionAttributeValues: values(privateSendReceiptSchema),
		}},
		types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
			TableName: &table, Key: map[string]types.AttributeValue{"pk": str(intentKey), "sk": str("PENDING")},
			ConditionExpression: aws.String(match + " AND #receipt=:receipt"), ExpressionAttributeNames: intentNames, ExpressionAttributeValues: intentValues,
		}},
		types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
			TableName: &table, Key: map[string]types.AttributeValue{"pk": str(recipientPrivateMessageKey(scope.Peer, id)), "sk": str("MESSAGE")},
			ConditionExpression: aws.String(messageMatch), ExpressionAttributeNames: messageNames, ExpressionAttributeValues: messageValues,
		}},
	)
	for _, access := range a.privateHistoryViews(protectedReadUint(p["ordinal"]), id, locatorID) {
		verify = append(verify, access.condition(table))
	}
	out, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: verify}, singleAttempt)
	if ctx.Err() != nil || !time.Now().Before(a.grant.ValidUntil) {
		return privatemessage.Receipt{}, privatemessage.ErrUnconfirmed
	}
	if privateSendConditionFailed(err, len(conditions)) {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	if err != nil || out == nil {
		return privatemessage.Receipt{}, privatemessage.ErrUnconfirmed
	}
	if digest != content {
		return privatemessage.Receipt{}, privatemessage.ErrConflict
	}
	return privatemessage.Receipt{Key: record.Key, ContentHash: record.ContentHash, ID: id}, nil
}
