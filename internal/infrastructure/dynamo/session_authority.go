package dynamo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/domain/session"
)

const (
	bindingSchema = "nexvox-protected-binding-v1"
	issuedSchema  = "nexvox-protected-session-v1"
)

// SessionAuthorityClient is restricted to exact point reads and protected-session transactions.
// SessionAuthorityClient 仅支持确切点读及受保护会话事务。
type SessionAuthorityClient interface {
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	TransactGetItems(context.Context, *dynamodb.TransactGetItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error)
	TransactWriteItems(context.Context, *dynamodb.TransactWriteItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error)
}

// SessionAuthority uses an explicitly dedicated authority table; it does not provision bindings.
// SessionAuthority 使用显式专用的权威数据表，不负责配置身份关联。
type SessionAuthority struct {
	authorityTable string
	client         SessionAuthorityClient
}

var _ identity.ProtectedSessionStore = (*SessionAuthority)(nil)
var _ identity.SealedSessionStore = (*SessionAuthority)(nil)

// NewSessionAuthority requires a dedicated operator-selected table and a bounded client.
// NewSessionAuthority 要求运营方选定专用数据表及有界客户端。
func NewSessionAuthority(authorityTable string, client SessionAuthorityClient) (*SessionAuthority, error) {
	if client == nil || !validSessionAuthorityTable(authorityTable) {
		return nil, identity.ErrInvalidConfig
	}
	return &SessionAuthority{authorityTable: authorityTable, client: client}, nil
}

// CurrentBinding performs a strong exact read of the independently provisioned account.
// CurrentBinding 对独立配置的账户执行确切强一致读取。
func (s *SessionAuthority) CurrentBinding(ctx context.Context, tenant channel.TenantID, account identity.UserID) (identity.SessionBinding, error) {
	if tenant.String() == "" || account.String() == "" {
		return identity.SessionBinding{}, identity.ErrNoBinding
	}
	key := protectedBindingKey(tenant, account)
	row, err := s.point(ctx, key)
	if err != nil {
		return identity.SessionBinding{}, err
	}
	return readProtectedBinding(row, key)
}

// Issue checks the exact binding fields and creates only a previously absent session digest.
// Issue 校验确切关联字段，并只写入此前不存在的会话摘要。
func (s *SessionAuthority) Issue(ctx context.Context, digest identity.SessionDigest, row identity.IssuedSession, expected identity.SessionBinding) error {
	return s.issue(ctx, digest, row, expected, nil)
}

func (s *SessionAuthority) issue(ctx context.Context, digest identity.SessionDigest, row identity.IssuedSession, expected identity.SessionBinding, additional []types.TransactWriteItem, options ...func(*dynamodb.Options)) error {
	if !sessionAuthorityContext(ctx) {
		return identity.ErrUnavailable
	}
	if digest == (identity.SessionDigest{}) || expected.Actor != row.Actor || !expected.Active ||
		!protectedActorValid(row.Actor) || !protectedTimesValid(row.ExpiresAt, expected.ValidUntil) ||
		row.Issuer.String() == "" || row.Audience.String() == "" {
		return identity.ErrNoBinding
	}
	key := protectedSessionKey(digest)
	item := protectedActorItem(row.Actor)
	item["pk"], item["sk"], item["schema"] = key["pk"], key["sk"], protectedS(issuedSchema)
	item["issuer"], item["audience"] = protectedS(row.Issuer.String()), protectedS(row.Audience.String())
	item["expires_ns"], item["ttl"] = protectedInt(row.ExpiresAt.UnixNano()), protectedUint(protectedCleanupSecond(row.ExpiresAt))
	names := map[string]string{"#s": "schema", "#t": "tenant", "#a": "account", "#c": "character", "#w": "world",
		"#g": "generation", "#r": "binding_revision", "#v": "valid_ns", "#b": "active"}
	values := map[string]types.AttributeValue{
		":s": protectedS(bindingSchema), ":t": item["tenant"], ":a": item["account"], ":c": item["character"], ":w": item["world"],
		":g": item["generation"], ":r": item["binding_revision"], ":v": protectedInt(expected.ValidUntil.UnixNano()), ":b": &types.AttributeValueMemberBOOL{Value: true},
	}
	items := []types.TransactWriteItem{
		{ConditionCheck: &types.ConditionCheck{
			TableName: aws.String(s.authorityTable), Key: protectedBindingKey(row.Actor.Tenant, row.Actor.Account),
			ConditionExpression:      aws.String("#s = :s AND #t = :t AND #a = :a AND #c = :c AND #w = :w AND #g = :g AND #r = :r AND #v = :v AND #b = :b"),
			ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		}},
		{Put: &types.Put{TableName: aws.String(s.authorityTable), Item: item, ConditionExpression: aws.String("attribute_not_exists(pk)")}},
	}
	items = append(items, additional...)
	out, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items}, options...)
	if ctx.Err() != nil || err != nil || out == nil {
		return identity.ErrUnavailable
	}
	return nil
}

// Read discovers an immutable session's account key, then rereads both exact points in one transaction.
// Read 找到不可变会话的账户键，然后在同一事务中重新读取两个确切数据项。
func (s *SessionAuthority) Read(ctx context.Context, digest identity.SessionDigest) (identity.IssuedSession, identity.SessionBinding, error) {
	if digest == (identity.SessionDigest{}) {
		return identity.IssuedSession{}, identity.SessionBinding{}, identity.ErrNoBinding
	}
	key := protectedSessionKey(digest)
	raw, err := s.point(ctx, key)
	if err != nil {
		return identity.IssuedSession{}, identity.SessionBinding{}, err
	}
	discovery, err := readIssuedSession(raw, key)
	if err != nil {
		return identity.IssuedSession{}, identity.SessionBinding{}, err
	}
	bindingKey := protectedBindingKey(discovery.Actor.Tenant, discovery.Actor.Account)
	return s.readPair(ctx, key, bindingKey, &discovery)
}

// ReadSealed uses exactly one transaction addressed by immutable sealed keys.
// The identity layer still validates the original row, current binding, and expiry.
// ReadSealed 通过不可变的密封键执行一次事务；身份层仍需校验原签发行、当前关联及有效期。
func (s *SessionAuthority) ReadSealed(ctx context.Context, lookup identity.SealedSessionLookup) (identity.IssuedSession, identity.SessionBinding, error) {
	digest, tenant, account := lookup.Keys()
	if digest == (identity.SessionDigest{}) || tenant.String() == "" || account.String() == "" {
		return identity.IssuedSession{}, identity.SessionBinding{}, identity.ErrNoBinding
	}
	row, binding, err := s.readPair(ctx, protectedSessionKey(digest), protectedBindingKey(tenant, account), nil, func(o *dynamodb.Options) {
		o.Retryer = aws.NopRetryer{}
		o.RetryMaxAttempts = 1
	})
	if err != nil {
		return identity.IssuedSession{}, identity.SessionBinding{}, err
	}
	if row.Actor.Tenant != tenant || row.Actor.Account != account {
		return identity.IssuedSession{}, identity.SessionBinding{}, identity.ErrUnavailable
	}
	return row, binding, nil
}

func (s *SessionAuthority) readPair(ctx context.Context, key, bindingKey map[string]types.AttributeValue, discovery *identity.IssuedSession, opts ...func(*dynamodb.Options)) (identity.IssuedSession, identity.SessionBinding, error) {
	if !sessionAuthorityContext(ctx) {
		return identity.IssuedSession{}, identity.SessionBinding{}, identity.ErrUnavailable
	}
	out, err := s.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
		{Get: &types.Get{TableName: aws.String(s.authorityTable), Key: key}},
		{Get: &types.Get{TableName: aws.String(s.authorityTable), Key: bindingKey}},
	}}, opts...)
	if ctx.Err() != nil || err != nil || out == nil || len(out.Responses) != 2 {
		return identity.IssuedSession{}, identity.SessionBinding{}, identity.ErrUnavailable
	}
	row, err := readIssuedSession(out.Responses[0].Item, key)
	if err != nil {
		return identity.IssuedSession{}, identity.SessionBinding{}, err
	}
	if discovery != nil && row != *discovery {
		return identity.IssuedSession{}, identity.SessionBinding{}, identity.ErrUnavailable
	}
	binding, err := readProtectedBinding(out.Responses[1].Item, bindingKey)
	if err != nil {
		return identity.IssuedSession{}, identity.SessionBinding{}, err
	}
	return row, binding, nil
}

func (s *SessionAuthority) point(ctx context.Context, key map[string]types.AttributeValue) (map[string]types.AttributeValue, error) {
	if !sessionAuthorityContext(ctx) {
		return nil, identity.ErrUnavailable
	}
	out, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(s.authorityTable), Key: key, ConsistentRead: aws.Bool(true),
	})
	if ctx.Err() != nil || err != nil || out == nil {
		return nil, identity.ErrUnavailable
	}
	return out.Item, nil
}

func protectedBindingKey(t channel.TenantID, a identity.UserID) map[string]types.AttributeValue {
	identityKey := sha256.Sum256([]byte(t.String() + "\x00" + a.String()))
	return map[string]types.AttributeValue{"pk": protectedS("binding#" + hex.EncodeToString(identityKey[:])), "sk": protectedS("v1")}
}

func protectedSessionKey(d identity.SessionDigest) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": protectedS("session#" + hex.EncodeToString(d[:])), "sk": protectedS("v1")}
}

func protectedActorItem(a identity.ProtectedActor) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"tenant": protectedS(a.Tenant.String()), "account": protectedS(a.Account.String()), "character": protectedS(a.Character.String()),
		"world": protectedS(a.World.String()), "generation": protectedUint(uint64(a.Generation)), "binding_revision": protectedUint(a.Revision),
	}
}

func decodeProtectedActor(item map[string]types.AttributeValue) (identity.ProtectedActor, bool) {
	tenant, e1 := channel.ParseTenantID(protectedText(item["tenant"]))
	account, e2 := identity.ParseUserID(protectedText(item["account"]))
	character, e3 := message.ParseID(protectedText(item["character"]))
	world, e4 := channel.ParseWorldID(protectedText(item["world"]))
	generation, revision := protectedReadUint(item["generation"]), protectedReadUint(item["binding_revision"])
	return identity.ProtectedActor{Tenant: tenant, Account: account, Character: character, World: world,
			Generation: session.Generation(generation), Revision: revision},
		e1 == nil && e2 == nil && e3 == nil && e4 == nil && generation > 0 && revision > 0
}

func readProtectedBinding(item, key map[string]types.AttributeValue) (identity.SessionBinding, error) {
	if len(item) == 0 {
		return identity.SessionBinding{}, identity.ErrNoBinding
	}
	actor, valid := decodeProtectedActor(item)
	active, activeOK := item["active"].(*types.AttributeValueMemberBOOL)
	until := protectedTime(item["valid_ns"])
	k := protectedBindingKey(actor.Tenant, actor.Account)
	if len(item) != 11 || !valid || !activeOK || active == nil || until.IsZero() ||
		!protectedExactKey(item, key) || !protectedExactKey(item, k) || protectedText(item["schema"]) != bindingSchema {
		return identity.SessionBinding{}, identity.ErrUnavailable
	}
	return identity.SessionBinding{Actor: actor, Active: active.Value, ValidUntil: until}, nil
}

func readIssuedSession(item, key map[string]types.AttributeValue) (identity.IssuedSession, error) {
	if len(item) == 0 {
		return identity.IssuedSession{}, identity.ErrNoBinding
	}
	actor, valid := decodeProtectedActor(item)
	issuer, e1 := message.ParseID(protectedText(item["issuer"]))
	audience, e2 := message.ParseID(protectedText(item["audience"]))
	expires := protectedTime(item["expires_ns"])
	if len(item) != 13 || !valid || e1 != nil || e2 != nil || expires.IsZero() ||
		protectedReadUint(item["ttl"]) != protectedCleanupSecond(expires) ||
		!protectedExactKey(item, key) || protectedText(item["schema"]) != issuedSchema {
		return identity.IssuedSession{}, identity.ErrUnavailable
	}
	return identity.IssuedSession{Actor: actor, Issuer: issuer, Audience: audience, ExpiresAt: expires}, nil
}

func protectedExactKey(item, key map[string]types.AttributeValue) bool {
	return protectedText(item["pk"]) == protectedText(key["pk"]) && protectedText(item["sk"]) == protectedText(key["sk"])
}

func protectedActorValid(a identity.ProtectedActor) bool {
	return a.Tenant.String() != "" && a.Account.String() != "" && a.Character.String() != "" &&
		a.World.String() != "" && a.Generation > 0 && a.Revision > 0
}

func protectedTimesValid(expiry, authority time.Time) bool {
	return expiry.UnixNano() > 0 && authority.UnixNano() > 0 && time.Unix(0, expiry.UnixNano()).Equal(expiry) &&
		time.Unix(0, authority.UnixNano()).Equal(authority) && !expiry.After(authority)
}

func sessionAuthorityContext(ctx context.Context) bool {
	if ctx == nil || ctx.Err() != nil {
		return false
	}
	_, bounded := ctx.Deadline()
	return bounded
}

func validSessionAuthorityTable(raw string) bool {
	if len(raw) < 3 || len(raw) > 255 {
		return false
	}
	for _, c := range raw {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return true
}

func protectedS(s string) types.AttributeValue { return &types.AttributeValueMemberS{Value: s} }
func protectedUint(n uint64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatUint(n, 10)}
}
func protectedInt(n int64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(n, 10)}
}
func protectedText(v types.AttributeValue) string {
	if s, ok := v.(*types.AttributeValueMemberS); ok && s != nil {
		return s.Value
	}
	return ""
}
func protectedReadUint(v types.AttributeValue) uint64 {
	if n, ok := v.(*types.AttributeValueMemberN); ok && n != nil {
		value, err := strconv.ParseUint(n.Value, 10, 64)
		if err == nil && strconv.FormatUint(value, 10) == n.Value {
			return value
		}
	}
	return 0
}
func protectedTime(v types.AttributeValue) time.Time {
	if n := protectedReadUint(v); n > 0 && n <= (1<<63)-1 {
		return time.Unix(0, int64(n)).UTC()
	}
	return time.Time{}
}

// Cleanup may run later, never before the first whole second at or after expiry.
// 清理可延后执行，但不早于到期时刻或其后的首个整秒。
func protectedCleanupSecond(expires time.Time) uint64 {
	seconds := uint64(expires.Unix())
	if expires.Nanosecond() > 0 {
		seconds++
	}
	return seconds
}
