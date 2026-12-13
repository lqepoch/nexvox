// Package dynamo builds transactional DynamoDB requests behind the storage adapter.
// dynamo 包在存储适配器内部构造 DynamoDB 事务请求。
package dynamo

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

const (
	schemaVersion = "nexvox-outbox-v1"
	receiptSK     = "RECEIPT"
	messageSK     = "MESSAGE"
	outboxSK      = "OUTBOX"
	maxBodyBytes  = 16 * 1024
	requestBudget = 3 * time.Second
)

// Intentionally omit provider exceptions: they can contain stored item contents.
// 有意省略服务商异常正文，因为它可能包含已存储的条目内容。
var (
	// ErrInvalid is a malformed request or configuration.
	// ErrInvalid 表示请求或配置有误。
	ErrInvalid = errors.New("invalid DynamoDB outbox request")
	// ErrConflict is an incompatible replay or an already used message ID.
	// ErrConflict 表示重放内容不匹配或消息标识已被使用。
	ErrConflict = errors.New("DynamoDB outbox conflict")
	// ErrCorrupt is a stored receipt that fails schema or integrity checks.
	// ErrCorrupt 表示已存储回执未通过模式或完整性校验。
	ErrCorrupt = errors.New("invalid stored DynamoDB outbox receipt")
	// ErrDeferred is a known contention or capacity rejection.
	// ErrDeferred 表示已知的事务争用或容量拒绝。
	ErrDeferred = errors.New("DynamoDB outbox write deferred")
	// ErrUnknown means no receipt was confirmed; retry the same logical request.
	// ErrUnknown 表示尚未确认回执；请重试同一逻辑请求。
	ErrUnknown = errors.New("DynamoDB outbox write not confirmed")
)

// Client is the narrow AWS SDK for Go v2 request seam. The caller owns all
// credential, transport, and endpoint configuration.
// Client 是精简的 AWS Go SDK v2 请求边界。凭证、传输和端点由调用方配置。
type Client interface {
	TransactWriteItems(context.Context, *dynamodb.TransactWriteItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error)
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
}

var _ Client = (*dynamodb.Client)(nil)

// Repository writes message, outbox, and idempotency records to a single table.
// This is the write-side adapter; it does not authorize, publish, claim or replay outbox jobs.
// Repository 在单表写入消息、发件箱和幂等记录。本适配器只负责写入，
// 不负责授权、发布、认领或重放发件箱任务。
type Repository struct {
	client      Client
	table       string
	layout      OutboxLayout
	diagnostics *logging.Pump
	writeFence  *routeWriteFence
}

// Receipt is the confirmed original message for a logical write request.
// Receipt 是逻辑写请求已确认提交的原始消息。
type Receipt struct {
	Route    channel.WorldChannelKey
	Envelope message.Envelope
}

// NewRepository accepts a preconfigured client and a literal table name.
// NewRepository 接收预配置客户端和字面量表名。
func NewRepository(client Client, table string) (*Repository, error) {
	return NewRepositoryWithLayout(client, table, OutboxLayoutV1)
}

// NewRepositoryWithLayout explicitly selects an outbox layout for new writes.
// Existing receipts can be replayed, but are never migrated by this adapter.
// NewRepositoryWithLayout 为新写入显式选择发件箱布局。历史回执可以重放，但适配器不迁移记录。
func NewRepositoryWithLayout(client Client, table string, layout OutboxLayout) (*Repository, error) {
	if client == nil || !validTable(table) || !layout.valid() {
		return nil, ErrInvalid
	}
	return &Repository{client: client, table: table, layout: layout}, nil
}

// Append commits the three stock conditional puts. An explicitly selected mode
// can also check the writer epoch and write a history pointer.
// If the write may have succeeded, it
// reads the authoritative receipt with strong consistency. An absent receipt
// cannot disprove an ambiguous write still in flight.
// Append 提交三个原有条件写入。显式模式还可校验代次并写入历史指针。如写入可能成功，则强一致读取权威回执。
// 没有读到回执，并不证明尚在途中的写入一定失败。
func (r *Repository) Append(ctx context.Context, route channel.WorldChannelKey, actor, idempotencyKey string, envelope message.Envelope) (Receipt, error) {
	receipt, err := r.append(ctx, route, actor, idempotencyKey, envelope, nil)
	if r.diagnostics != nil {
		logAppendOutcome(r.diagnostics, err)
	}
	return receipt, err
}

func (r *Repository) append(ctx context.Context, route channel.WorldChannelKey, actor, idempotencyKey string, envelope message.Envelope, protected *protectedWorldWrite) (Receipt, error) {
	body := envelope.Body()
	accepted, err := envelope.AcceptedAt().MarshalText()
	if err != nil || !route.Valid() || (r.writeFence != nil && (route != r.writeFence.route || protected != nil)) ||
		!validID(actor) || !validID(idempotencyKey) ||
		envelope.ID().String() == "" || envelope.AcceptedAt().IsZero() || len(body) > maxBodyBytes || !utf8.ValidString(body) {
		return Receipt{}, ErrInvalid
	}
	if envelope.IsReply() && (protected == nil || protected.reply.history == 0 || protected.reply.original != envelope.ReplyTarget()) {
		return Receipt{}, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, requestBudget)
	defer cancel()

	tenant, world, topic := route.Tenant().String(), route.World().String(), route.Channel().String()
	intent := hash(schemaVersion, tenant, world, topic, body)
	receiptNS := "#SEND#"
	if protected != nil {
		receiptNS = "#PROTECTED-SEND#"
		intent = hash(intent, protected.issued.Actor.Character.String())
	}
	if envelope.IsReply() {
		intent = hash(intent, "protected-world-reply-v1", envelope.ReplyTarget().String())
	}
	receiptPK := "TENANT#" + tenant + receiptNS + hash(actor, idempotencyKey)
	messagePK := messagePartitionKey(route.Tenant(), envelope.ID())
	outboxPK, outboxSchema := r.layout.address(route.Tenant(), envelope.ID())
	messageSchema := schemaVersion
	if protected != nil {
		// A legacy reader must not be able to claim or hydrate a protected intent.
		// 旧版读取器不得认领受保护意图或获取其消息正文。
		messagePK, outboxPK = protectedWorldAddresses(route.Tenant(), envelope.ID())
		messageSchema, outboxSchema = protectedWorldMessageSchema, protectedWorldOutboxSchema
	}
	acceptedAt := string(accepted)
	token := r.layout.writeToken(r.table, receiptPK, messagePK, outboxPK, intent, acceptedAt)
	if protected != nil {
		token = hash(r.table, receiptPK, messagePK, outboxPK, outboxSchema, intent, acceptedAt)[:32]
	}

	msg := item(messagePK, messageSK, tenant, world, topic, envelope.ID().String(), acceptedAt)
	msg["schema"] = str(messageSchema)
	msg["body"] = str(body)
	if protected != nil {
		// Preserve the identity that satisfied the transaction, not a later binding or client payload.
		// 保留满足事务条件的身份，而不是之后的绑定或客户端载荷。
		for key, value := range protectedActorItem(protected.issued.Actor) {
			msg[key] = value
		}
	}
	outbox := item(outboxPK, outboxSK, tenant, world, topic, envelope.ID().String(), acceptedAt)
	outbox["schema"], outbox["state"] = str(outboxSchema), str("pending")
	receipt := item(receiptPK, receiptSK, tenant, world, topic, envelope.ID().String(), acceptedAt)
	receipt["intent"] = str(intent)
	receipt["body_hash"] = str(hash(body))
	if envelope.IsReply() {
		msg[protectedReplyAttribute] = str(envelope.ReplyTarget().String())
		receipt["reply"] = &types.AttributeValueMemberBOOL{Value: true}
	}
	if protected != nil && protected.grant.revision != 0 {
		revision := protectedUint(protected.grant.revision)
		receipt["send_grant_revision"] = revision
		msg["send_grant_revision"] = revision
		outbox["send_grant_revision"] = revision
	}

	if protected != nil && protected.audience.revision != 0 {
		msg["schema"], outbox["schema"], receipt["schema"] =
			str(protectedAudienceMessageSchema), str(protectedAudienceOutboxSchema), str(protectedAudienceReceiptSchema)
		revision := protectedUint(protected.audience.revision)
		receipt["audience_revision"] = revision
		msg["audience_revision"] = revision
		outbox["audience_revision"] = revision
	}

	items := []types.TransactWriteItem{r.put(msg), r.put(outbox), r.put(receipt)}
	if r.writeFence != nil {
		// Version the SDK request, not its logical receipt key or intent.
		// 对 SDK 请求分版本，不更改逻辑回执键或意图。
		items = append([]types.TransactWriteItem{r.writeFence.condition(r.table)}, items...)
		if layout := r.writeFence.history; layout != nil {
			pointer, err := PlanHistoryPointerPut(r.table, *layout, route, r.writeFence.epoch, envelope)
			if err != nil {
				return Receipt{}, ErrInvalid
			}
			// These immutable attributes describe only this committed write.
			// They do not change logical reconciliation or establish route coverage.
			// 这些不可变字段只描述本次提交，不改变逻辑对账，也不证明路由覆盖。
			receipt["write_profile"] = str(indexedWriterProfile)
			receipt["writer_epoch"] = number(int64(r.writeFence.epoch))
			token = r.writeFence.historyWriteToken(token, pointer.Put.Item)
			items = append(items, pointer)
		} else {
			token = r.writeFence.writeToken(token)
		}
	}
	if protected != nil {
		items = append(protected.conditions(r.table), items...)
		token = protected.token(token)
		if protected.audience.revision != 0 {
			// This index is exact for new audience-fenced writes; it cannot cover an older unindexed window.
			// 此索引只覆盖新接收方栅栏写入，不能证明旧未索引时间窗的覆盖。
			layout := HistoryLayout{Route: route, Epoch: 1, Shards: 4, AudienceRevision: protected.audience.revision}
			pointer, err := PlanHistoryPointerPut(r.table, layout, route, layout.Epoch, envelope)
			if err != nil {
				return Receipt{}, ErrInvalid
			}
			items = append(items, pointer)
			token = hash(protectedHistoryPointerSchema, token, getString(pointer.Put.Item, "pk"), getString(pointer.Put.Item, "sk"))[:32]
		}
		if protected.grant.revision != 0 {
			marker, err := newProtectedWorldDueMarker(route, envelope.ID(), envelope.AcceptedAt(), protected.grant.revision, protected.audience.revision)
			if err != nil {
				return Receipt{}, err
			}
			items = append(items, r.put(marker))
			// Keep the provider token bound to the exact transaction shape across rollout.
			// 发布切换期间，将提供方幂等令牌绑定到确切的事务形态。
			token = hash(protectedWorldDueSchema, token, getString(marker, "pk"), getString(marker, "sk"))[:32]
		}
	}
	writeOut, writeErr := r.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		ClientRequestToken: &token,
		TransactItems:      items,
	}, singleAttempt)
	writeConfirmed := writeErr == nil && (protected == nil || writeOut != nil)
	if protected != nil && (ctx.Err() != nil || !time.Now().Before(protected.deadline)) {
		return Receipt{}, ErrUnknown
	}
	if writeConfirmed {
		return Receipt{Route: route, Envelope: envelope}, nil
	}
	if err := ctx.Err(); err != nil {
		return Receipt{}, unknown(err)
	}
	if protected != nil {
		return protected.reconcile(ctx, r.table, route, receiptPK, intent, body, writeErr)
	}

	out, readErr := r.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &r.table, Key: map[string]types.AttributeValue{"pk": str(receiptPK), "sk": str(receiptSK)},
		ConsistentRead: boolPtr(true),
	}, singleAttempt)
	if err := ctx.Err(); err != nil {
		return Receipt{}, unknown(err)
	}
	if readErr != nil || out == nil {
		return Receipt{}, ErrUnknown
	}
	if len(out.Item) != 0 {
		return replay(out.Item, route, receiptPK, intent, body)
	}
	// A conditional cancellation without a receipt (fence or item
	// collision) retains the existing sanitized conflict classification.
	// 缺少回执的条件拒绝（栅栏或条目冲突）仍使用现有脱敏冲突分类。
	return Receipt{}, classify(writeErr)
}

func (r *Repository) put(row map[string]types.AttributeValue) types.TransactWriteItem {
	condition := "attribute_not_exists(#pk)"
	return types.TransactWriteItem{Put: &types.Put{
		TableName: &r.table, Item: row,
		ConditionExpression: &condition, ExpressionAttributeNames: map[string]string{"#pk": "pk"},
	}}
}

func item(pk, sk, tenant, world, topic, id, accepted string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": str(pk), "sk": str(sk), "schema": str(schemaVersion),
		"tenant": str(tenant), "world": str(world), "channel": str(topic),
		"message_id": str(id), "accepted_at": str(accepted),
	}
}

func replay(row map[string]types.AttributeValue, route channel.WorldChannelKey, pk, intent, body string) (Receipt, error) {
	return replayWithSchema(row, route, pk, intent, body, schemaVersion)
}

func replayProtectedAudience(row map[string]types.AttributeValue, route channel.WorldChannelKey, pk, intent, body string, original message.ID) (Receipt, error) {
	flag, has := row["reply"]
	typed, ok := flag.(*types.AttributeValueMemberBOOL)
	if has && (!ok || typed == nil || !typed.Value) {
		return Receipt{}, ErrCorrupt
	}
	if has && original == (message.ID{}) {
		// A plain retry did not authorize inspection of the original context.
		// 普通消息重试没有授权检查原文。
		return Receipt{}, identity.ErrUnauthenticated
	}
	receipt, err := replayWithSchema(row, route, pk, intent, body, protectedAudienceReceiptSchema)
	if err != nil {
		return Receipt{}, err
	}
	if !has {
		if original != (message.ID{}) {
			return Receipt{}, ErrCorrupt
		}
		return receipt, nil
	}
	withReply, err := message.NewReplyEnvelope(receipt.Envelope.ID(), body, receipt.Envelope.AcceptedAt(), original)
	if err != nil {
		return Receipt{}, ErrCorrupt
	}
	receipt.Envelope = withReply
	return receipt, nil
}

func replayWithSchema(row map[string]types.AttributeValue, route channel.WorldChannelKey, pk, intent, body, schema string) (Receipt, error) {
	id, idErr := message.ParseID(getString(row, "message_id"))
	at, atErr := time.Parse(time.RFC3339Nano, getString(row, "accepted_at"))
	storedIntent := getString(row, "intent")
	bodyHash := getString(row, "body_hash")
	if idErr != nil || atErr != nil || at.IsZero() || !validDigest(storedIntent) || !validDigest(bodyHash) ||
		getString(row, "pk") != pk || getString(row, "sk") != receiptSK || getString(row, "schema") != schema ||
		getString(row, "tenant") != route.Tenant().String() {
		return Receipt{}, ErrCorrupt
	}
	if storedIntent != intent {
		return Receipt{}, ErrConflict
	}
	if getString(row, "world") != route.World().String() || getString(row, "channel") != route.Channel().String() ||
		bodyHash != hash(body) {
		return Receipt{}, ErrCorrupt
	}
	envelope, err := message.NewEnvelope(id, body, at)
	if err != nil {
		return Receipt{}, ErrCorrupt
	}
	return Receipt{Route: route, Envelope: envelope}, nil
}

func classify(writeErr error) error {
	var canceled *types.TransactionCanceledException
	if errors.As(writeErr, &canceled) {
		for _, reason := range canceled.CancellationReasons {
			if reason.Code == nil {
				continue
			}
			switch *reason.Code {
			case "ConditionalCheckFailed":
				return ErrConflict
			case "TransactionConflict", "ProvisionedThroughputExceeded", "ThrottlingError":
				return ErrDeferred
			}
		}
	}
	return ErrUnknown
}

func unknown(err error) error {
	return errors.Join(ErrUnknown, err)
}

func singleAttempt(options *dynamodb.Options) {
	options.RetryMaxAttempts = 1
}

func str(value string) types.AttributeValue {
	return &types.AttributeValueMemberS{Value: value}
}

func boolPtr(value bool) *bool {
	return &value
}

func getString(row map[string]types.AttributeValue, field string) string {
	if s, ok := row[field].(*types.AttributeValueMemberS); ok && s != nil {
		return s.Value
	}
	return ""
}

func validID(raw string) bool {
	_, err := message.ParseID(raw)
	return err == nil
}

func validDigest(raw string) bool {
	if len(raw) != hex.EncodedLen(sha256.Size) {
		return false
	}
	_, err := hex.DecodeString(raw)
	return err == nil
}

func validTable(name string) bool {
	if len(name) < 3 || len(name) > 255 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.') {
			return false
		}
	}
	return true
}

func hash(parts ...string) string {
	h := sha256.New()
	var size [8]byte
	for _, part := range parts {
		binary.BigEndian.PutUint64(size[:], uint64(len(part)))
		_, _ = h.Write(size[:])
		_, _ = h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil))
}
