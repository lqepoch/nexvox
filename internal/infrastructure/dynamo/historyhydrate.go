package dynamo

import (
	"context"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// HistoryBatchClient is the exact-key batch read port of an injected SDK client.
// HistoryBatchClient 为注入的 SDK 客户端提供精确键的批量读取接口。
type HistoryBatchClient interface {
	BatchGetItem(context.Context, *dynamodb.BatchGetItemInput, ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error)
}

var _ HistoryBatchClient = (*dynamodb.Client)(nil)

// HistoryHydrator reads existing immutable message rows after trusted pointer retrieval.
// HistoryHydrator 在可信指针读取完成后读取现有的不可变消息记录。
type HistoryHydrator struct {
	client HistoryBatchClient
	table  string
}

// NewHistoryHydrator requires a preconfigured batch client and literal table name.
// NewHistoryHydrator 要求使用预配置的批量客户端和字面量表名。
func NewHistoryHydrator(client HistoryBatchClient, table string) (*HistoryHydrator, error) {
	if client == nil || !validTable(table) {
		return nil, ErrHistoryPlan
	}
	return &HistoryHydrator{client, table}, nil
}

// Hydrate loads at most page+one exact immutable V1 message rows. This adapter
// does not establish authority, coverage, retention, or redaction eligibility.
// The caller must check those before egress and fail closed on changed authority.
// Hydrate 最多加载页面大小加一条确切的不可变 V1 消息记录。本适配器不确立权限、
// 覆盖范围、保留范围或脱敏资格。调用方必须在返回消息前校验并拒绝权限变化。
func (h *HistoryHydrator) Hydrate(ctx context.Context, route channel.WorldChannelKey, candidates []HistoryCandidate) ([]message.Envelope, error) {
	return h.hydrate(ctx, route, 0, candidates)
}

// HydrateProtectedAudience checks immutable audience-bound rows from an independently authorized protected index.
// HydrateProtectedAudience 检查独立授权的受保护索引对应的不可变接收方绑定记录。
func (h *HistoryHydrator) HydrateProtectedAudience(ctx context.Context, layout HistoryLayout, candidates []HistoryCandidate) ([]message.Envelope, error) {
	if !layout.valid() || layout.AudienceRevision == 0 {
		return nil, ErrHistoryPlan
	}
	return h.hydrate(ctx, layout.Route, layout.AudienceRevision, candidates)
}

func (h *HistoryHydrator) hydrate(ctx context.Context, route channel.WorldChannelKey, audience uint64, candidates []HistoryCandidate) ([]message.Envelope, error) {
	if ctx == nil || h == nil || h.client == nil || !route.Valid() || len(candidates) > historyMaxPage+1 {
		return nil, ErrHistoryPlan
	}
	ctx, cancel := context.WithTimeout(ctx, requestBudget)
	defer cancel()
	if ctx.Err() != nil {
		return nil, ErrHistoryUnavailable
	}
	index := make(map[string]int, len(candidates))
	pending := make([]string, 0, len(candidates))
	out := make([]message.Envelope, len(candidates))
	for i, c := range candidates {
		at, ok := normalizeHistoryTime(c.AcceptedAt)
		key := messagePartitionKey(route.Tenant(), c.ID)
		if audience != 0 {
			key, _ = protectedWorldAddresses(route.Tenant(), c.ID)
		}
		if _, dup := index[key]; !ok || c.ID.String() == "" || dup {
			return nil, ErrHistoryPlan
		}
		if i > 0 {
			prev := candidates[i-1]
			if at.After(prev.AcceptedAt) || (at.Equal(prev.AcceptedAt) && c.ID.String() >= prev.ID.String()) {
				return nil, ErrHistoryPlan
			}
		}
		index[key] = i
		pending = append(pending, key)
	}
	for attempt := 0; len(pending) > 0 && attempt < 2; attempt++ {
		if ctx.Err() != nil {
			return nil, ErrHistoryUnavailable
		}
		if attempt == 1 {
			timer := time.NewTimer(5 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ErrHistoryUnavailable
			case <-timer.C:
			}
		}
		expected := make(map[string]bool, len(pending))
		for _, pk := range pending {
			expected[pk] = true
		}
		result, err := h.client.BatchGetItem(ctx, h.batch(pending, audience != 0), func(o *dynamodb.Options) { o.Retryer = aws.NopRetryer{}; o.RetryMaxAttempts = 1 })
		if err != nil || ctx.Err() != nil || result == nil {
			return nil, ErrHistoryUnavailable
		}
		if len(result.Responses) > 1 || (len(result.Responses) == 1 && result.Responses[h.table] == nil) {
			return nil, ErrHistoryUnavailable
		}
		items := result.Responses[h.table]
		if len(items) > len(pending) {
			return nil, ErrHistoryUnavailable
		}
		for _, row := range items {
			pk := getString(row, "pk")
			if !expected[pk] {
				return nil, ErrHistoryUnavailable
			}
			i := index[pk]
			e, ok := hydrateHistoryRowForAudience(route, pk, candidates[i], row, audience)
			if !ok {
				return nil, ErrHistoryUnavailable
			}
			out[i] = e
			delete(expected, pk)
		}
		nextSet, exists := result.UnprocessedKeys[h.table]
		if len(result.UnprocessedKeys) > 1 || (len(result.UnprocessedKeys) == 1 && !exists) || len(nextSet.Keys) != len(expected) {
			return nil, ErrHistoryUnavailable
		}
		pending = pending[:0]
		for _, key := range nextSet.Keys {
			pk := getString(key, "pk")
			if len(key) != 2 || getString(key, "sk") != messageSK || !expected[pk] {
				return nil, ErrHistoryUnavailable
			}
			pending = append(pending, pk)
			delete(expected, pk)
		}
	}
	if len(pending) != 0 || ctx.Err() != nil {
		return nil, ErrHistoryUnavailable
	}
	return out, nil
}

func (h *HistoryHydrator) batch(keys []string, protected bool) *dynamodb.BatchGetItemInput {
	out := make([]map[string]types.AttributeValue, 0, len(keys))
	for _, key := range keys {
		out = append(out, map[string]types.AttributeValue{"pk": str(key), "sk": str(messageSK)})
	}
	fields := types.KeysAndAttributes{
		Keys: out, ConsistentRead: aws.Bool(true),
		ProjectionExpression: aws.String("#pk, #sk, #schema, #tenant, #world, #channel, #id, #at, #body"),
		ExpressionAttributeNames: map[string]string{
			"#pk": "pk", "#sk": "sk", "#schema": "schema", "#tenant": "tenant", "#world": "world",
			"#channel": "channel", "#id": "message_id", "#at": "accepted_at", "#body": "body",
		},
	}
	if protected {
		fields.ExpressionAttributeNames["#audience"] = "audience_revision"
		fields.ExpressionAttributeNames["#reply"] = protectedReplyAttribute
		fields.ProjectionExpression = aws.String(aws.ToString(fields.ProjectionExpression) + ", #audience, #reply")
	}
	return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{h.table: fields}}
}

func hydrateHistoryRow(route channel.WorldChannelKey, pk string, c HistoryCandidate, row map[string]types.AttributeValue) (message.Envelope, bool) {
	return hydrateHistoryRowForAudience(route, pk, c, row, 0)
}

func hydrateHistoryRowForAudience(route channel.WorldChannelKey, pk string, c HistoryCandidate, row map[string]types.AttributeValue, audience uint64) (message.Envelope, bool) {
	size, schema := 9, schemaVersion
	if audience != 0 {
		size, schema = 10, protectedAudienceMessageSchema
		if _, has := row[protectedReplyAttribute]; has {
			size++
		}
		if protectedReadUint(row["audience_revision"]) != audience {
			return message.Envelope{}, false
		}
	}
	if len(row) != size || getString(row, "pk") != pk || getString(row, "sk") != messageSK ||
		getString(row, "schema") != schema || getString(row, "tenant") != route.Tenant().String() ||
		getString(row, "world") != route.World().String() || getString(row, "channel") != route.Channel().String() ||
		getString(row, "message_id") != c.ID.String() || getString(row, "accepted_at") != c.AcceptedAt.UTC().Format(time.RFC3339Nano) {
		return message.Envelope{}, false
	}
	body, ok := row["body"].(*types.AttributeValueMemberS)
	if !ok || body == nil || len(body.Value) > maxBodyBytes || !utf8.ValidString(body.Value) {
		return message.Envelope{}, false
	}
	e, err := decodeProtectedWorldEnvelope(row, c.ID, body.Value, c.AcceptedAt, audience)
	return e, err == nil
}
