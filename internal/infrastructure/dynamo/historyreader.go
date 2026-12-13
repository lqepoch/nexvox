package dynamo

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/message"
)

// ErrHistoryUnavailable indicates an incomplete, corrupt or failed provider read.
// ErrHistoryUnavailable 表示服务端读取不完整、损坏或失败。
var ErrHistoryUnavailable = errors.New("DynamoDB history candidates unavailable")

// HistoryQueryClient is the base-table Query port of a preconfigured SDK client.
// HistoryQueryClient 是预配置 SDK 客户端的基础表 Query 接口。
type HistoryQueryClient interface {
	Query(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
}

var _ HistoryQueryClient = (*dynamodb.Client)(nil)

// HistoryReader retrieves validated pointer metadata only; it does not
// authorize a viewer, establish retention coverage or release message bodies.
// HistoryReader 仅检索经过验证的指针元数据；不检查查看者权限、历史覆盖范围或返回消息正文。
type HistoryReader struct {
	client HistoryQueryClient
	table  string
}

// NewHistoryReader builds a dormant reader with a literal table and injected client.
// NewHistoryReader 使用字面量表名和注入的客户端创建尚未启用的读取器。
func NewHistoryReader(client HistoryQueryClient, table string) (*HistoryReader, error) {
	if client == nil || !validTable(table) {
		return nil, ErrHistoryPlan
	}
	return &HistoryReader{client, table}, nil
}

// HistoryCandidate identifies an immutable message without containing its body.
// HistoryCandidate 标识不可变的消息，不携带正文。
type HistoryCandidate struct {
	ID         message.ID
	AcceptedAt time.Time
}

// Candidates reads one page plus at most one lookahead after upstream
// authorization, using only the trusted layout and no provider cursors.
// Callers must independently verify coverage and current authorization.
// Candidates 在上游授权之后，只使用可信布局读取一页及最多一条预读记录，
// 不使用服务商游标。调用方必须独立校验历史覆盖范围和当前权限。
func (r *HistoryReader) Candidates(ctx context.Context, l HistoryLayout, w HistoryWindow, a HistoryAnchor, size uint32) ([]HistoryCandidate, error) {
	if r == nil || r.client == nil || ctx == nil {
		return nil, ErrHistoryPlan
	}
	buckets, err := l.Plan(w, a, size)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, requestBudget)
	defer cancel()
	k := int(size) + 1
	out := make([]HistoryCandidate, 0, k)
	seen := make(map[message.ID]struct{}, k)
	calls := 0
	for _, bucket := range buckets {
		var candidates []HistoryCandidate
		for _, p := range bucket.Partitions {
			if ctx.Err() != nil || calls >= historyMaxDays*8 || p.Limit > historyMaxPage+2 {
				return nil, ErrHistoryUnavailable
			}
			calls++
			result, err := r.client.Query(ctx, historyQuery(r.table, p, l.AudienceRevision != 0), func(o *dynamodb.Options) { o.Retryer = aws.NopRetryer{}; o.RetryMaxAttempts = 1 })
			if err != nil || ctx.Err() != nil || result == nil || len(result.Items) > p.Limit ||
				(len(result.LastEvaluatedKey) > 0 && len(result.Items) < p.Limit) {
				return nil, ErrHistoryUnavailable
			}
			prev := ""
			for _, row := range result.Items {
				c, sk, ok := readHistoryPointer(l, p, row)
				if !ok || (prev != "" && sk >= prev) {
					return nil, ErrHistoryUnavailable
				}
				prev = sk
				if sk == p.DropSortKey {
					continue
				}
				if _, dup := seen[c.ID]; dup || c.ID == a.ID {
					return nil, ErrHistoryUnavailable
				}
				seen[c.ID] = struct{}{}
				candidates = append(candidates, c)
			}
			if key := result.LastEvaluatedKey; len(key) > 0 && (len(key) != 2 || getString(key, "pk") != p.PartitionKey || getString(key, "sk") != prev) {
				return nil, ErrHistoryUnavailable
			}
		}
		slices.SortFunc(candidates, func(a, b HistoryCandidate) int {
			if a.AcceptedAt.After(b.AcceptedAt) {
				return -1
			}
			if a.AcceptedAt.Before(b.AcceptedAt) {
				return 1
			}
			if a.ID.String() > b.ID.String() {
				return -1
			}
			if a.ID.String() < b.ID.String() {
				return 1
			}
			return 0
		})
		out = append(out, candidates[:min(k-len(out), len(candidates))]...)
		if len(out) == k {
			break
		}
	}
	if ctx.Err() != nil {
		return nil, ErrHistoryUnavailable
	}
	return out, nil
}

const historyPointerSchema = "nexvox-history-v1"
const protectedHistoryPointerSchema = "nexvox-protected-world-history-v1"

func historyQuery(table string, p HistoryPartitionPlan, protected bool) *dynamodb.QueryInput {
	query := &dynamodb.QueryInput{
		TableName: &table, ConsistentRead: aws.Bool(true), ScanIndexForward: aws.Bool(false), Limit: aws.Int32(int32(p.Limit)),
		KeyConditionExpression: aws.String("#pk = :pk AND #sk BETWEEN :lower AND :upper"),
		ProjectionExpression:   aws.String("#pk, #sk, #schema, #tenant, #world, #channel, #epoch, #id, #at"),
		ExpressionAttributeNames: map[string]string{
			"#pk": "pk", "#sk": "sk", "#schema": "schema", "#tenant": "tenant", "#world": "world",
			"#channel": "channel", "#epoch": "layout_epoch", "#id": "message_id", "#at": "accepted_at",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{":pk": str(p.PartitionKey), ":lower": str(p.LowerSortKey), ":upper": str(p.UpperSortKey)},
	}
	if protected {
		query.ExpressionAttributeNames["#audience"] = "audience_revision"
		query.ProjectionExpression = aws.String(aws.ToString(query.ProjectionExpression) + ", #audience")
	}
	return query
}

func readHistoryPointer(l HistoryLayout, p HistoryPartitionPlan, row map[string]types.AttributeValue) (HistoryCandidate, string, bool) {
	size, schema := 9, historyPointerSchema
	if l.AudienceRevision != 0 {
		size, schema = 10, protectedHistoryPointerSchema
		if protectedReadUint(row["audience_revision"]) != l.AudienceRevision {
			return HistoryCandidate{}, "", false
		}
	}
	if len(row) != size || getString(row, "schema") != schema ||
		getString(row, "tenant") != l.Route.Tenant().String() || getString(row, "world") != l.Route.World().String() ||
		getString(row, "channel") != l.Route.Channel().String() || getString(row, "pk") != p.PartitionKey {
		return HistoryCandidate{}, "", false
	}
	epoch, ok := row["layout_epoch"].(*types.AttributeValueMemberN)
	if !ok || epoch == nil || epoch.Value != strconv.FormatUint(uint64(l.Epoch), 10) {
		return HistoryCandidate{}, "", false
	}
	rawTime := getString(row, "accepted_at")
	if len(rawTime) != len(historyUTCTime) {
		return HistoryCandidate{}, "", false
	}
	at, err := time.Parse(historyUTCTime, rawTime)
	if err != nil || at.Format(historyUTCTime) != rawTime {
		return HistoryCandidate{}, "", false
	}
	id, err := message.ParseID(getString(row, "message_id"))
	if err != nil {
		return HistoryCandidate{}, "", false
	}
	expected, err := l.Key(at, id)
	sk := getString(row, "sk")
	if err != nil || expected.PartitionKey != p.PartitionKey || expected.SortKey != sk || sk < p.LowerSortKey || sk > p.UpperSortKey {
		return HistoryCandidate{}, "", false
	}
	return HistoryCandidate{id, at}, sk, true
}
