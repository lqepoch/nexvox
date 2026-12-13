package dynamo

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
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

const (
	privateInboxReadLimit = 6
	privateInboxProbe     = 16
	privateInboxCursorMax = 384
)

type privateInboxIndex interface {
	DescribeTable(context.Context, *dynamodb.DescribeTableInput, ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error)
	Query(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
}

// PrivateInbox shares the exact private writer, locator and history owners.
// PrivateInbox 复用确切的私信写入、定位与历史所有者。
type PrivateInbox struct {
	route  *AuthoritativePrivateRoute
	query  privateInboxIndex
	cursor cipher.AEAD
	since  time.Time
}

type inboxCursor struct {
	Through  time.Time `json:"through"`
	After    string    `json:"after"`
	Deadline int64     `json:"deadline"`
}

type inboxViewer struct {
	viewer      channel.PrivateParticipant
	incarnation message.ID
	part        string
	aad         []byte
	until       time.Time
}

// PrivateInboxEntry is visible to its verified viewer; its locator grants no rights.
// PrivateInboxEntry 仅向经核验的查看者可见；定位引用不授予权限。
type PrivateInboxEntry struct {
	Conversation message.ID
	Activity     time.Time
	Preview      string
	Unread       bool
	Ordinal      uint64
}

func (PrivateInboxEntry) String() string   { return "[redacted private inbox entry]" }
func (PrivateInboxEntry) GoString() string { return "[redacted private inbox entry]" }

// PrivateInboxPage reports bounded index coverage, not an exhaustive history claim.
// PrivateInboxPage 报告有界索引范围，不代表完整历史。
type PrivateInboxPage struct {
	Entries []PrivateInboxEntry
	Next    string
	Since   time.Time
}

// NewPrivateInbox provisions a bounded index view and keeps its writes inside the existing private transaction.
// NewPrivateInbox 配置有界索引视图，并继续将写入纳入已有私信事务。
func NewPrivateInbox(ctx context.Context, route *AuthoritativePrivateRoute, query privateInboxIndex, key []byte, since time.Time) (*PrivateInbox, error) {
	if ctx == nil || route == nil || route.history == nil || route.sender == nil || query == nil || len(key) != 32 || since.UnixNano() <= 0 || !since.Before(time.Now()) {
		return nil, privatemessage.ErrInvalid
	}
	var nonzero byte
	for _, b := range key {
		nonzero |= b
	}
	if nonzero == 0 {
		return nil, privatemessage.ErrInvalid
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, privatemessage.ErrInvalid
	}
	cursor, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, privatemessage.ErrInvalid
	}
	check, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	table := route.history.messages
	description, err := query.DescribeTable(check, &dynamodb.DescribeTableInput{TableName: &table}, singleAttempt)
	if err != nil || description == nil || !validPrivateInboxTable(table, description.Table) || check.Err() != nil {
		return nil, privatemessage.ErrUnconfirmed
	}

	sender := *route.sender
	sender.inboxProjection = true
	copyOfRoute := *route
	copyOfRoute.sender = &sender
	return &PrivateInbox{route: &copyOfRoute, query: query, cursor: cursor, since: since.UTC()}, nil
}

func validPrivateInboxTable(name string, table *types.TableDescription) bool {
	if table == nil || aws.ToString(table.TableName) != name || table.TableStatus != types.TableStatusActive ||
		!privateInboxKeySchema(table.KeySchema, "pk", "sk") {
		return false
	}
	required := map[string]bool{"pk": false, "sk": false, inboxIndexPK: false, inboxIndexSK: false}
	for _, definition := range table.AttributeDefinitions {
		name := aws.ToString(definition.AttributeName)
		if found, wanted := required[name]; wanted {
			if found || definition.AttributeType != types.ScalarAttributeTypeS {
				return false
			}
			required[name] = true
		}
	}
	for _, found := range required {
		if !found {
			return false
		}
	}

	for _, index := range table.GlobalSecondaryIndexes {
		if aws.ToString(index.IndexName) == PrivateInboxIndex {
			return index.IndexStatus == types.IndexStatusActive &&
				privateInboxKeySchema(index.KeySchema, inboxIndexPK, inboxIndexSK) &&
				index.Projection != nil && index.Projection.ProjectionType == types.ProjectionTypeKeysOnly &&
				len(index.Projection.NonKeyAttributes) == 0
		}
	}
	return false
}

func privateInboxKeySchema(keys []types.KeySchemaElement, hash, order string) bool {
	return len(keys) == 2 && aws.ToString(keys[0].AttributeName) == hash && keys[0].KeyType == types.KeyTypeHash &&
		aws.ToString(keys[1].AttributeName) == order && keys[1].KeyType == types.KeyTypeRange
}

// Route returns the same authoritative private operations with the selected inbox projection.
// Route 返回启用所选会话投影的同一套权威私信操作。
func (i *PrivateInbox) Route() *AuthoritativePrivateRoute {
	if i == nil {
		return nil
	}
	return i.route
}

func (i *PrivateInbox) viewer(ctx context.Context, ref identity.SessionReference) (inboxViewer, error) {
	var none inboxViewer
	proof, err := ref.PrivateDiscoveryFence(ctx)
	if err != nil {
		return none, identity.ErrUnauthenticated
	}
	lookup, issued, until, valid := proof.StorageSnapshot()
	digest, tenant, account := lookup.Keys()
	h := i.route.history
	v, err := channel.NewPrivateParticipant(tenant, account.String())
	if err != nil || !valid || tenant != h.tenant || digest == (identity.SessionDigest{}) || !privateHistoryLive(ctx, until) {
		return none, identity.ErrUnauthenticated
	}
	row, err := h.authority.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &h.authority.authorityTable, Key: privateSenderAnchorKey(digest), ConsistentRead: aws.Bool(true),
	}, singleAttempt)
	if err != nil || row == nil || !privateHistoryLive(ctx, until) {
		return none, privatemessage.ErrUnconfirmed
	}
	anchor, err := readPrivateSenderAnchor(digest, issued.Actor, row.Item)
	if err != nil {
		return none, privatemessage.ErrDenied
	}
	part := inboxViewerKey(v, anchor.incarnation)
	aad := append([]byte("nexvox-private-inbox-v1\x00"+part+"\x00"), digest[:]...)
	return inboxViewer{viewer: v, incarnation: anchor.incarnation, part: part, aad: aad, until: until}, nil
}

// List releases only current authorized private inbox records from a bounded candidate page.
// List 只从有界候选页返回当前已授权的私信会话记录。
func (i *PrivateInbox) List(ctx context.Context, ref identity.SessionReference, limit int, token string) (PrivateInboxPage, error) {
	if i == nil || ctx == nil || limit < 1 || limit > privateInboxReadLimit || len(token) > privateInboxCursorMax {
		return PrivateInboxPage{}, privatemessage.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	v, err := i.viewer(ctx, ref)
	if err != nil {
		return PrivateInboxPage{}, err
	}
	cursor, err := i.openCursor(v, token)
	if err != nil {
		return PrivateInboxPage{}, err
	}
	h := i.route.history
	upper := inboxOrderCeiling(cursor.Through)
	operator := "<="
	if cursor.After != "" {
		upper, operator = cursor.After, "<"
	}
	out, err := i.query.Query(ctx, &dynamodb.QueryInput{
		TableName: &h.messages, IndexName: aws.String(PrivateInboxIndex),
		KeyConditionExpression:    aws.String("#viewer=:viewer AND #order " + operator + " :upper"),
		ExpressionAttributeNames:  map[string]string{"#viewer": inboxIndexPK, "#order": inboxIndexSK},
		ExpressionAttributeValues: map[string]types.AttributeValue{":viewer": str(v.part), ":upper": str(upper)},
		Limit:                     aws.Int32(privateInboxProbe), ScanIndexForward: aws.Bool(false),
	}, singleAttempt)
	if err != nil || out == nil || len(out.Items) > privateInboxProbe || !privateHistoryLive(ctx, v.until) {
		return PrivateInboxPage{}, privatemessage.ErrUnconfirmed
	}
	page := PrivateInboxPage{Entries: []PrivateInboxEntry{}, Since: i.since}
	previous := upper
	for n, indexRow := range out.Items {
		order := getString(indexRow, inboxIndexSK)
		at, locator, valid := splitInboxOrder(order)
		if !valid || getString(indexRow, "pk") != v.part || getString(indexRow, inboxIndexPK) != v.part || getString(indexRow, "sk") != "CONVERSATION#"+locator.String() ||
			(n > 0 || operator == "<") && order >= previous || at.After(cursor.Through) {
			return PrivateInboxPage{}, privatemessage.ErrUnconfirmed
		}
		previous = order
		if at.Before(i.since) {
			break
		}
		row, err := h.authority.client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: &h.messages, ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{"pk": str(v.part), "sk": str("CONVERSATION#" + locator.String())},
		}, singleAttempt)
		if err != nil || row == nil || !privateHistoryLive(ctx, v.until) {
			return PrivateInboxPage{}, privatemessage.ErrUnconfirmed
		}
		p, exact := decodeInboxProjection(v.viewer, v.incarnation, locator, row.Item)
		if !exact || getString(row.Item, inboxIndexSK) != order {
			continue
		}
		pair, err := channel.NewPrivatePair(v.viewer, p.peer)
		if err != nil {
			continue
		}
		epoch := privatePairEpochFor(pair, v.viewer, p.viewerInc, p.peerInc)
		messages, proof, err := h.readSelectedWindowProof(ctx, ref, pair, v.viewer, privatepolicy.PeerReference{}, locator, p.ordinal, 1, epoch, privatePeerAlias{})
		if errors.Is(err, privatemessage.ErrUnconfirmed) || ctx.Err() != nil {
			return PrivateInboxPage{}, privatemessage.ErrUnconfirmed
		}
		visibility := [2]uint64{proof.facts.blocks.directions[0].revision, proof.facts.blocks.directions[1].revision}
		if err != nil || len(messages) != 1 || proof.facts.locator != locator || proof.facts.observedOrdinal != p.ordinal ||
			visibility != p.blocks || messages[0].Ordinal != p.ordinal {
			continue
		}
		if len(page.Entries) == limit {
			next, err := i.sealCursor(v, cursor, inboxOrderKey(page.Entries[limit-1].Activity, page.Entries[limit-1].Conversation))
			if err != nil {
				return PrivateInboxPage{}, err
			}
			page.Next = next
			break
		}
		page.Entries = append(page.Entries, PrivateInboxEntry{
			Conversation: locator, Activity: p.acceptedAt, Preview: inboxPreview(messages[0].Body),
			Unread: p.unread(proof.selfMarker), Ordinal: p.ordinal,
		})
	}
	if page.Next == "" && len(out.LastEvaluatedKey) != 0 && previous != upper {
		if at, _, valid := splitInboxOrder(previous); valid && !at.Before(i.since) {
			page.Next, err = i.sealCursor(v, cursor, previous)
			if err != nil {
				return PrivateInboxPage{}, err
			}
		}
	}
	if !privateHistoryLive(ctx, v.until) {
		return PrivateInboxPage{}, privatemessage.ErrDenied
	}
	if _, err := ref.Revalidate(ctx); err != nil {
		return PrivateInboxPage{}, identity.ErrUnauthenticated
	}
	return page, nil
}

func inboxPreview(body string) string {
	const maxBytes = 256
	if len(body) <= maxBytes {
		return body
	}
	for n := maxBytes; n >= maxBytes-utf8.UTFMax; n-- {
		if utf8.RuneStart(body[n]) {
			return body[:n]
		}
	}
	return ""
}

func inboxOrderCeiling(at time.Time) string {
	return strings.SplitN(inboxOrderKey(at, message.ID{}), "#", 2)[0] + "#~"
}

func splitInboxOrder(raw string) (time.Time, message.ID, bool) {
	ts, id, sep := strings.Cut(raw, "#")
	if !sep || len(ts) != 20 {
		return time.Time{}, message.ID{}, false
	}
	n, e := strconv.ParseInt(ts, 10, 64)
	locator, le := message.ParseID(id)
	if e != nil || le != nil || n <= 0 {
		return time.Time{}, message.ID{}, false
	}
	at := time.Unix(0, n).UTC()
	return at, locator, inboxOrderKey(at, locator) == raw
}

func (i *PrivateInbox) sealCursor(v inboxViewer, state inboxCursor, after string) (string, error) {
	state.After = after
	body, err := json.Marshal(state)
	if err != nil || !time.Now().Before(time.UnixMilli(state.Deadline)) {
		return "", privatemessage.ErrDenied
	}
	wire := i.cursor.Seal(nil, nil, body, v.aad)
	clear(body)
	out := base64.RawURLEncoding.EncodeToString(wire)
	if len(out) > privateInboxCursorMax {
		return "", privatemessage.ErrUnconfirmed
	}
	return out, nil
}

func (i *PrivateInbox) openCursor(v inboxViewer, token string) (inboxCursor, error) {
	now := time.Now().UTC()
	if token == "" {
		return inboxCursor{Through: now, Deadline: minPrivateTime(v.until, now.Add(time.Minute)).UnixMilli()}, nil
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || base64.RawURLEncoding.EncodeToString(raw) != token {
		return inboxCursor{}, privatemessage.ErrDenied
	}
	data, err := i.cursor.Open(nil, nil, raw, v.aad)
	if err != nil {
		return inboxCursor{}, privatemessage.ErrDenied
	}
	defer clear(data)
	var state inboxCursor
	if json.Unmarshal(data, &state) != nil || !now.Before(time.UnixMilli(state.Deadline)) ||
		state.Through.After(now) || state.Through.Before(i.since) || !state.Through.Before(v.until) {
		return inboxCursor{}, privatemessage.ErrDenied
	}
	at, _, valid := splitInboxOrder(state.After)
	if !valid || at.Before(i.since) || at.After(state.Through) {
		return inboxCursor{}, privatemessage.ErrDenied
	}
	return state, nil
}

func (i *PrivateInbox) read(ctx context.Context, ref identity.SessionReference, locator message.ID, ordinal uint64, limit int) ([]PrivateHistoryResult, privateVerifiedHistory, error) {
	if i == nil || ctx == nil {
		return nil, privateVerifiedHistory{}, privatemessage.ErrDenied
	}
	h := i.route.history
	pair, viewer, epoch, err := h.selectInboxLocator(ctx, ref, locator)
	if err != nil {
		return nil, privateVerifiedHistory{}, err
	}
	return h.readSelectedWindowProof(ctx, ref, pair, viewer, privatepolicy.PeerReference{}, locator, ordinal, limit, epoch, privatePeerAlias{})
}

// Read reads the exact owned history without asking the caller for a reverse peer alias.
// Read 读取确切的自有会话历史，无需客户端提供反向对端别名。
func (i *PrivateInbox) Read(ctx context.Context, ref identity.SessionReference, locator message.ID, size int) ([]PrivateHistoryResult, error) {
	rows, _, err := i.read(ctx, ref, locator, 0, size)
	return rows, err
}

// Acknowledge advances the existing self marker only for the exact visible message evidence.
// Acknowledge 只为确切可见的消息凭据推进已有自身阅读标记。
func (i *PrivateInbox) Acknowledge(ctx context.Context, ref identity.SessionReference, locator, id message.ID, ordinal uint64) error {
	if ordinal == 0 || id.String() == "" {
		return privatemessage.ErrInvalid
	}
	rows, proof, err := i.read(ctx, ref, locator, ordinal, 1)
	if err != nil {
		return err
	}
	if len(rows) != 1 || rows[0].ID != id || rows[0].Ordinal != ordinal {
		return privatemessage.ErrDenied
	}
	return i.route.history.advancePrivateMarker(ctx, proof, rows[0])
}
