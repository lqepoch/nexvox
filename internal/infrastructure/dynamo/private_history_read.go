package dynamo

import (
	"context"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

const privateHistoryGrantSchema = "nexvox-private-history-grant-v1"

// PrivateHistory reads one exact current private message for an already-authenticated viewer.
// PrivateHistory 为已认证查看者读取一条确切且当前获准的私信。
type PrivateHistory struct {
	authority *SessionAuthority
	messages  string
	tenant    channel.TenantID
}

// NewPrivateHistory selects one explicit, unmounted durable history scope.
// NewPrivateHistory 选择一个显式的尚未挂载的持久历史作用域。
func NewPrivateHistory(authority *SessionAuthority, messages string, tenant channel.TenantID) (*PrivateHistory, error) {
	if authority == nil || authority.client == nil || messages == authority.authorityTable || !validTable(messages) || tenant.String() == "" {
		return nil, privatemessage.ErrInvalid
	}
	return &PrivateHistory{authority: authority, messages: messages, tenant: tenant}, nil
}

// PrivateHistoryResult is a scoped read result, not a pagination or delivery receipt.
// PrivateHistoryResult 是限定范围的读取结果，不是分页或投递凭证。
type PrivateHistoryResult struct {
	ID      message.ID
	Ordinal uint64
	Body    string
}

func (PrivateHistoryResult) String() string   { return "[redacted private history result]" }
func (PrivateHistoryResult) GoString() string { return "[redacted private history result]" }

type privateHistoryReadRequest struct {
	pair          channel.PrivatePair
	viewer, other channel.PrivateParticipant
	peerRef       privatepolicy.PeerReference
	locator       message.ID
	digest        identity.SessionDigest
	issued        identity.IssuedSession
	deadline      time.Time
}

type privateHistoryFacts struct {
	anchor          privateSenderAnchor
	viewer          privateCanonicalAccount
	peer            privatePeerAccount
	blocks          privateBlockFence
	grantRevision   uint64
	locator         message.ID
	epoch           privatePairEpoch
	observedOrdinal uint64
}

type privateHistoryWitness struct {
	pointer privateHistoryPointer
	blocks  [2]uint64
}

// ReadPoint requires an independently allowed history grant both before body lookup and at release.
// ReadPoint 要求在读取正文前及返回时分别具备独立的历史读取授权。
func (h *PrivateHistory) ReadPoint(ctx context.Context, reference identity.SessionReference, pair channel.PrivatePair, viewer channel.PrivateParticipant, peerRef privatepolicy.PeerReference, ordinal uint64) (PrivateHistoryResult, error) {
	if ordinal == 0 {
		return PrivateHistoryResult{}, privatemessage.ErrDenied
	}
	return h.read(ctx, reference, pair, viewer, peerRef, ordinal)
}

// ReadLatest selects the last committed ordinal from the first authorized snapshot.
// ReadLatest 从首次授权快照选择最后一个已提交序号。
func (h *PrivateHistory) ReadLatest(ctx context.Context, reference identity.SessionReference, pair channel.PrivatePair, viewer channel.PrivateParticipant, peerRef privatepolicy.PeerReference) (PrivateHistoryResult, error) {
	return h.read(ctx, reference, pair, viewer, peerRef, 0)
}

func (h *PrivateHistory) read(ctx context.Context, reference identity.SessionReference, pair channel.PrivatePair, viewer channel.PrivateParticipant, peerRef privatepolicy.PeerReference, ordinal uint64) (PrivateHistoryResult, error) {
	rows, err := h.readWindow(ctx, reference, pair, viewer, peerRef, ordinal, 1, privatePairEpoch{}, privatePeerAlias{})
	if err != nil {
		return PrivateHistoryResult{}, err
	}
	return rows[0], nil
}

// ReadRecent returns the newest contiguous authorized messages in descending commit order.
// No partial page or metadata is returned on an authorization, epoch or integrity failure.
// ReadRecent 按提交顺序倒序返回最近连续且获准的私信。
// 授权、可见性世代或完整性检查失败时，不返回部分结果或元数据。
func (h *PrivateHistory) ReadRecent(ctx context.Context, reference identity.SessionReference, pair channel.PrivatePair, viewer channel.PrivateParticipant, peerRef privatepolicy.PeerReference, limit int) ([]PrivateHistoryResult, error) {
	return h.readWindow(ctx, reference, pair, viewer, peerRef, 0, limit, privatePairEpoch{}, privatePeerAlias{})
}

type privateVerifiedHistory struct {
	request    privateHistoryReadRequest
	facts      privateHistoryFacts
	mostRecent privateHistoryWitness
	selfMarker uint64
}

func (h *PrivateHistory) readWindow(ctx context.Context, reference identity.SessionReference, pair channel.PrivatePair, viewer channel.PrivateParticipant, peerRef privatepolicy.PeerReference, ordinal uint64, limit int, expected privatePairEpoch, expectedAlias privatePeerAlias) ([]PrivateHistoryResult, error) {
	rows, _, err := h.readWindowProof(ctx, reference, pair, viewer, peerRef, ordinal, limit, expected, expectedAlias)
	return rows, err
}

func (h *PrivateHistory) readWindowProof(ctx context.Context, reference identity.SessionReference, pair channel.PrivatePair, viewer channel.PrivateParticipant, peerRef privatepolicy.PeerReference, ordinal uint64, limit int, expected privatePairEpoch, expectedAlias privatePeerAlias) ([]PrivateHistoryResult, privateVerifiedHistory, error) {
	return h.readSelectedWindowProof(ctx, reference, pair, viewer, peerRef, message.ID{}, ordinal, limit, expected, expectedAlias)
}

func (h *PrivateHistory) readSelectedWindowProof(ctx context.Context, reference identity.SessionReference, pair channel.PrivatePair,
	viewer channel.PrivateParticipant, peerRef privatepolicy.PeerReference, locator message.ID, ordinal uint64, limit int,
	expected privatePairEpoch, expectedAlias privatePeerAlias,
) ([]PrivateHistoryResult, privateVerifiedHistory, error) {
	if h == nil || h.authority == nil || ctx == nil || pair.Tenant() != h.tenant ||
		(peerRef.String() == "") == (locator.String() == "") || locator.String() != "" && expected == (privatePairEpoch{}) ||
		limit < 1 || limit > privatemessage.MaxRecent {
		return nil, privateVerifiedHistory{}, privatemessage.ErrDenied
	}
	other, ok := pair.Other(viewer)
	if !ok {
		return nil, privateVerifiedHistory{}, privatemessage.ErrDenied
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	proof, err := reference.PrivatePairFence(ctx, pair)
	if err != nil {
		return nil, privateVerifiedHistory{}, privatemessage.ErrDenied
	}
	lookup, issued, deadline, ok := proof.StorageSnapshot(pair, viewer)
	digest, _, _ := lookup.Keys()
	if !ok || digest == (identity.SessionDigest{}) {
		return nil, privateVerifiedHistory{}, privatemessage.ErrDenied
	}
	req := privateHistoryReadRequest{pair: pair, viewer: viewer, other: other, peerRef: peerRef, locator: locator, digest: digest, issued: issued, deadline: deadline}
	sourceFailure := privatemessage.ErrDenied
	if locator.String() != "" {
		sourceFailure = privatemessage.ErrUnconfirmed
	}
	row, err := h.authority.client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &h.authority.authorityTable,
		Key: privateSenderAnchorKey(digest), ConsistentRead: aws.Bool(true)}, singleAttempt)
	if err != nil || row == nil {
		return nil, privateVerifiedHistory{}, sourceFailure
	}
	anchor, err := readPrivateSenderAnchor(digest, issued.Actor, row.Item)
	if err != nil {
		return nil, privateVerifiedHistory{}, privatemessage.ErrDenied
	}
	var unavailable bool
	first, _, ok := h.readFacts(ctx, req, anchor, ordinal, nil, nil, &unavailable)
	if unavailable {
		return nil, privateVerifiedHistory{}, sourceFailure
	}
	if !ok || expected != (privatePairEpoch{}) && expected != first.epoch ||
		expectedAlias != (privatePeerAlias{}) && expectedAlias != first.peer.alias {
		return nil, privateVerifiedHistory{}, privatemessage.ErrDenied
	}
	if ordinal == 0 {
		ordinal = first.observedOrdinal
	}
	keys := make([]privateHistoryPointer, 0, limit)
	for i := 0; i < limit && uint64(i) < ordinal; i++ {
		keys = append(keys, privateHistoryPointer{viewer: viewer, incarnation: first.viewer.incarnation, locator: first.locator, ordinal: ordinal - uint64(i)})
	}
	pointerRows := h.readPointerRows(ctx, keys)
	if len(keys) != 0 && len(pointerRows) != len(keys) {
		return nil, privateVerifiedHistory{}, sourceFailure
	}
	if len(keys) == 0 || !privateHistoryLive(ctx, deadline) {
		return nil, privateVerifiedHistory{}, privatemessage.ErrDenied
	}
	witnesses := make([]privateHistoryWitness, 0, len(keys))
	seen := make(map[string]struct{}, len(keys))
	for i, key := range keys {
		witness, ok := confirmPrivateHistoryPointer(req, first, key, pointerRows[i].Item)
		if !ok {
			// The locator API returns a coherent prefix, not history from before a block change.
			// 定位引用 API 返回一致的可见前缀，不返回屏蔽状态变更前的历史。
			if locator.String() != "" && i != 0 && earlierPrivateVisibility(req, first, key, pointerRows[i].Item) {
				break
			}
			return nil, privateVerifiedHistory{}, privatemessage.ErrDenied
		}
		if _, duplicate := seen[witness.pointer.messageKey]; duplicate {
			return nil, privateVerifiedHistory{}, privatemessage.ErrDenied
		}
		seen[witness.pointer.messageKey] = struct{}{}
		witnesses = append(witnesses, witness)
	}
	var marker uint64
	var includeMarker *uint64
	if req.locator.String() != "" {
		includeMarker = &marker
	}
	again, bodies, ok := h.readFacts(ctx, req, anchor, ordinal, witnesses, includeMarker, &unavailable)
	if unavailable {
		return nil, privateVerifiedHistory{}, sourceFailure
	}
	if !ok || len(bodies) != len(witnesses) || again.observedOrdinal < first.observedOrdinal || !privateHistoryLive(ctx, deadline) {
		return nil, privateVerifiedHistory{}, privatemessage.ErrDenied
	}
	// A later commit does not invalidate the already-selected, coherently verified window.
	// 后续提交不影响已选中且一致性核验通过的窗口。
	again.observedOrdinal = first.observedOrdinal
	if again != first {
		return nil, privateVerifiedHistory{}, privatemessage.ErrDenied
	}
	return bodies, privateVerifiedHistory{request: req, facts: first, mostRecent: witnesses[0], selfMarker: marker}, nil
}

func (h *PrivateHistory) readPointerRows(ctx context.Context, keys []privateHistoryPointer) []types.ItemResponse {
	switch len(keys) {
	case 0:
		return nil
	case 1:
		out, err := h.authority.client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &h.messages,
			Key: keys[0].key(), ConsistentRead: aws.Bool(true)}, singleAttempt)
		if err != nil || out == nil {
			return nil
		}
		return []types.ItemResponse{{Item: out.Item}}
	default:
		items := make([]types.TransactGetItem, 0, len(keys))
		for _, p := range keys {
			items = append(items, privateHistoryGet(h.messages, p.key()))
		}
		out, err := h.authority.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: items}, singleAttempt)
		if err != nil || out == nil {
			return nil
		}
		return out.Responses
	}
}

func privateHistoryGet(table string, key map[string]types.AttributeValue) types.TransactGetItem {
	return types.TransactGetItem{Get: &types.Get{TableName: &table, Key: key}}
}

func privateHistoryLive(ctx context.Context, until time.Time) bool {
	return ctx.Err() == nil && time.Now().Before(until)
}

func privateHistoryGrantKey(viewer, other channel.PrivateParticipant) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": str("private-history-grant#" + hash(viewer.Tenant().String(), viewer.Account(), other.Account())), "sk": str("v1"),
	}
}

func (h *PrivateHistory) readFacts(ctx context.Context, req privateHistoryReadRequest, anchor privateSenderAnchor, ordinal uint64, witnesses []privateHistoryWitness, marker *uint64, unavailable *bool) (privateHistoryFacts, []PrivateHistoryResult, bool) {
	var none privateHistoryFacts
	var empty []PrivateHistoryResult
	s := h.authority
	get := privateHistoryGet
	rowKey := protectedSessionKey(req.digest)
	bindingKey := protectedBindingKey(req.issued.Actor.Tenant, req.issued.Actor.Account)
	grantKey := privateHistoryGrantKey(req.viewer, req.other)
	first, second := req.pair.Participants()
	peerProof := get(s.authorityTable, privatePeerAliasKey(h.tenant, req.peerRef))
	if req.locator.String() != "" {
		peerProof = get(h.messages, privateLocatorKey(req.pair.Tenant(), req.locator))
	}
	items := []types.TransactGetItem{
		get(s.authorityTable, rowKey), get(s.authorityTable, bindingKey), get(s.authorityTable, privateSenderAnchorKey(req.digest)),
		get(s.authorityTable, privateSenderDirectoryKey(h.tenant, anchor.tag)), get(s.authorityTable, privatePeerAccountKey(req.viewer)),
		peerProof, get(s.authorityTable, privatePeerAccountKey(req.other)), get(s.authorityTable, grantKey),
		get(s.authorityTable, privateBlockKey(first, second)), get(s.authorityTable, privateBlockKey(second, first)),
		get(h.messages, privateForwardKey(req.pair)),
	}
	bodyBase := len(items)
	if len(witnesses) != 0 {
		if req.locator.String() == "" {
			items = append(items, get(h.messages, privateReverseKey(req.pair, witnesses[0].pointer.locator)))
			bodyBase++
		}
		for _, witness := range witnesses {
			p := witness.pointer
			items = append(items, get(h.messages, p.key()), get(h.messages, map[string]types.AttributeValue{"pk": str(p.messageKey), "sk": str("MESSAGE")}))
		}
		if marker != nil {
			items = append(items, get(h.messages, privateReadMarkerKey(witnesses[0])))
		}
	}
	out, err := s.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: items}, singleAttempt)
	if err != nil || out == nil || len(out.Responses) != len(items) {
		*unavailable = true
		return none, empty, false
	}
	if !privateHistoryLive(ctx, req.deadline) {
		return none, empty, false
	}
	r := out.Responses
	issued, ie := readIssuedSession(r[0].Item, rowKey)
	binding, be := readProtectedBinding(r[1].Item, bindingKey)
	current, ae := readPrivateSenderAnchor(req.digest, req.issued.Actor, r[2].Item)
	viewer, ve := readPrivateCanonicalAccount(req.viewer, anchor.incarnation, r[4].Item)
	var peer privatePeerAccount
	var le, pe error
	if req.locator.String() == "" {
		var alias privatePeerAlias
		alias, le = readPrivatePeerAlias(req.other, req.peerRef, r[5].Item)
		peer, pe = readPrivatePeerAccount(alias, r[6].Item)
	} else {
		incarnation, err := message.ParseID(getString(r[6].Item, "incarnation"))
		peer.account, pe = readPrivateCanonicalAccount(req.other, incarnation, r[6].Item)
		le = err
	}
	if ie != nil || be != nil || ae != nil || ve != nil || le != nil || pe != nil || issued != req.issued ||
		!binding.Active || binding.Actor != issued.Actor || !time.Now().Before(binding.ValidUntil) ||
		current != anchor || !anchor.currentDirectory(r[3].Item) {
		return none, empty, false
	}
	grant := r[7].Item
	allowed, typed := grant["allowed"].(*types.AttributeValueMemberBOOL)
	revision := protectedReadUint(grant["revision"])
	if len(grant) != 10 || !protectedExactKey(grant, grantKey) || getString(grant, "schema") != privateHistoryGrantSchema ||
		getString(grant, "tenant") != h.tenant.String() || getString(grant, "viewer") != req.viewer.Account() ||
		getString(grant, "peer") != req.other.Account() || getString(grant, "viewer_incarnation") != viewer.incarnation.String() ||
		getString(grant, "peer_incarnation") != peer.account.incarnation.String() || revision == 0 || !typed || allowed == nil || !allowed.Value {
		return none, empty, false
	}
	blocks, err := decodePrivateBlockFence(req.pair, r[8:10])
	epoch := privatePairEpochFor(req.pair, req.viewer, viewer.incarnation, peer.account.incarnation)
	if err != nil || len(r[10].Item) == 0 {
		return none, empty, false
	}
	locator, err := readPrivateLocator(req.pair, epoch, r[10].Item)
	if err != nil || locator.create || locator.ordinal < ordinal ||
		req.locator.String() != "" && (locator.id != req.locator || !confirmPrivateHistoryReverse(req.pair, epoch, req.locator, r[5].Item)) {
		return none, empty, false
	}
	facts := privateHistoryFacts{anchor: anchor, viewer: viewer, peer: peer, blocks: blocks, grantRevision: revision, locator: locator.id, epoch: epoch, observedOrdinal: locator.ordinal}
	if len(witnesses) == 0 {
		return facts, empty, true
	}
	if req.locator.String() == "" && !confirmPrivateHistoryReverse(req.pair, epoch, locator.id, r[11].Item) {
		return none, empty, false
	}
	bodies := make([]PrivateHistoryResult, 0, len(witnesses))
	for i, witness := range witnesses {
		p := witness.pointer
		offset := bodyBase + 2*i
		if verified, ok := confirmPrivateHistoryPointer(req, facts, p, r[offset].Item); !ok || verified != witness {
			return none, empty, false
		}
		body, ok := exactPrivateHistoryBody(req, facts, p, r[offset+1].Item)
		if !ok {
			return none, empty, false
		}
		bodies = append(bodies, body)
	}
	if marker != nil {
		ordinal, ok := exactInboxMarker(witnesses[0], out.Responses[len(out.Responses)-1].Item, facts.observedOrdinal)
		if !ok {
			return none, empty, false
		}
		*marker = ordinal
	}
	return facts, bodies, privateHistoryLive(ctx, req.deadline)
}

func earlierPrivateVisibility(req privateHistoryReadRequest, current privateHistoryFacts, p privateHistoryPointer, row map[string]types.AttributeValue) bool {
	older := current
	changed := false
	for idx, field := range [2]string{"first_block_revision", "second_block_revision"} {
		n := protectedReadUint(row[field])
		latest := current.blocks.directions[idx].revision
		if n > latest || !exactInboxNumber(row[field], n) {
			return false
		}
		changed = changed || n < latest
		older.blocks.directions[idx].revision = n
	}
	_, exact := confirmPrivateHistoryPointer(req, older, p, row)
	return changed && exact
}

func confirmPrivateHistoryPointer(req privateHistoryReadRequest, facts privateHistoryFacts, p privateHistoryPointer, row map[string]types.AttributeValue) (privateHistoryWitness, bool) {
	id, err := message.ParseID(getString(row, "message_id"))
	bodyKey := getString(row, "message_key")
	revisions := [2]uint64{protectedReadUint(row["first_block_revision"]), protectedReadUint(row["second_block_revision"])}
	expected := [2]uint64{facts.blocks.directions[0].revision, facts.blocks.directions[1].revision}
	if err != nil || len(row) != 12 || !protectedExactKey(row, p.key()) || getString(row, "schema") != privateHistoryPointerSchema ||
		getString(row, "tenant") != req.pair.Tenant().String() || getString(row, "viewer") != req.viewer.Account() ||
		getString(row, "viewer_incarnation") != facts.viewer.incarnation.String() || getString(row, "locator") != facts.locator.String() ||
		protectedReadUint(row["ordinal"]) != p.ordinal || revisions != expected ||
		(bodyKey != recipientPrivateMessageKey(req.viewer, id) && bodyKey != recipientPrivateMessageKey(req.other, id)) {
		return privateHistoryWitness{}, false
	}
	p.messageID, p.messageKey = id, bodyKey
	return privateHistoryWitness{pointer: p, blocks: revisions}, true
}

func confirmPrivateHistoryReverse(pair channel.PrivatePair, epoch privatePairEpoch, id message.ID, row map[string]types.AttributeValue) bool {
	first, second := pair.Participants()
	return len(row) == 9 && protectedExactKey(row, privateReverseKey(pair, id)) && getString(row, "schema") == privatePairReverseSchema &&
		getString(row, "tenant") == pair.Tenant().String() && getString(row, "first") == first.Account() &&
		getString(row, "second") == second.Account() && getString(row, "locator") == id.String() &&
		getString(row, "first_incarnation") == epoch.first.String() && getString(row, "second_incarnation") == epoch.second.String()
}

func exactPrivateHistoryBody(req privateHistoryReadRequest, facts privateHistoryFacts, p privateHistoryPointer, row map[string]types.AttributeValue) (PrivateHistoryResult, bool) {
	recipient, sender := req.viewer, req.other
	recipientInc, senderInc := facts.viewer.incarnation, facts.peer.account.incarnation
	if p.messageKey == recipientPrivateMessageKey(req.other, p.messageID) {
		recipient, sender = req.other, req.viewer
		recipientInc, senderInc = facts.peer.account.incarnation, facts.viewer.incarnation
	}
	body, ok := row["body"].(*types.AttributeValueMemberS)
	if len(row) != 14 || !protectedExactKey(row, map[string]types.AttributeValue{"pk": str(p.messageKey), "sk": str("MESSAGE")}) ||
		getString(row, "schema") != privateSendMessageSchema || getString(row, "tenant") != req.pair.Tenant().String() ||
		getString(row, "recipient") != recipient.Account() || getString(row, "sender") != sender.Account() ||
		getString(row, "peer_incarnation") != recipientInc.String() || getString(row, "sender_incarnation") != senderInc.String() ||
		getString(row, "message_id") != p.messageID.String() || getString(row, "locator") != facts.locator.String() ||
		protectedReadUint(row["ordinal"]) != p.ordinal || !ok || body == nil || len(body.Value) == 0 ||
		len(body.Value) > privatemessage.MaxBodyBytes || !utf8.ValidString(body.Value) {
		return PrivateHistoryResult{}, false
	}
	return PrivateHistoryResult{ID: p.messageID, Ordinal: p.ordinal, Body: body.Value}, true
}
