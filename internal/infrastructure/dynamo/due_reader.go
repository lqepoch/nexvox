package dynamo

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const dueQueryBudget = 250 * time.Millisecond

var errDueUnavailable = errors.New("DynamoDB due marker page unavailable")

type dueQueryClient interface {
	Query(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
}

type dueReader struct {
	client  dueQueryClient
	planner *duePlanner
	table   string
}

type dueHint struct {
	id               message.ID
	when             time.Time
	revision         uint64
	audienceRevision uint64
}

type dueBatchPage struct {
	lane         dueLane
	hints        []dueHint
	continuation *dueCheckpoint
}

func newDueReader(client dueQueryClient, planner *duePlanner, table string) (*dueReader, error) {
	if client == nil || planner == nil || !validTable(table) {
		return nil, errDuePlan
	}
	return &dueReader{client, planner, table}, nil
}

// readTurn materializes at most one authenticated page per scheduled lane;
// the caller must process admitted hints before saving their checkpoints.
// readTurn 每个排定分片至多读取一页经过认证的数据；调用方处理提示之后才能保存检查点。
func (r *dueReader) readTurn(parent context.Context, cursor, limit int, cutoff time.Time, epoch uint64, checkpoints map[dueLane]dueCheckpoint) ([]dueBatchPage, int, error) {
	if parent == nil || r == nil || len(checkpoints) > maxDueBatch {
		return nil, cursor, errDuePlan
	}
	lanes, next, err := r.planner.turn(cursor, limit)
	if err != nil {
		return nil, cursor, err
	}
	pages := make([]duePage, 0, len(lanes))
	used := 0
	for _, lane := range lanes {
		p, err := r.planner.page(lane, cutoff, epoch)
		if err != nil {
			return nil, cursor, err
		}
		if c, ok := checkpoints[lane]; ok {
			used++
			p, err = r.planner.resume(p, c)
			if err != nil {
				return nil, cursor, err
			}
		}
		pages = append(pages, p)
	}
	if used != len(checkpoints) {
		return nil, cursor, errDuePlan
	}

	ctx, cancel := context.WithTimeout(parent, time.Duration(len(pages))*dueQueryBudget)
	defer cancel()
	out := make([]dueBatchPage, 0, len(pages))
	type identity struct {
		tenant  channel.TenantID
		message message.ID
	}
	seen := make(map[identity]bool)
	for _, p := range pages {
		got, err := r.readPage(ctx, p)
		if err != nil {
			return nil, cursor, err
		}
		for _, h := range got.hints {
			id := identity{p.lane.config.tenant, h.id}
			if seen[id] {
				return nil, cursor, errDueUnavailable
			}
			seen[id] = true
		}
		out = append(out, got)
	}
	if ctx.Err() != nil {
		return nil, cursor, errDueUnavailable
	}
	return out, next, nil
}

func (r *dueReader) readPage(parent context.Context, p duePage) (dueBatchPage, error) {
	return readDuePage(parent, r.client, r.table, p, dueProjection{revision: "schedule_revision"}, r.planner.seal)
}

type dueProjection struct {
	revision      string
	schema        string
	audienceBound bool
}

// readDuePage owns the provider query and its exact continuation witness for both outbox domains.
// readDuePage 为两个发件箱域统一管理提供方查询及其确切续页证据。
func readDuePage(parent context.Context, client dueQueryClient, table string, p duePage, fields dueProjection,
	seal func(duePage, string, string) (dueCheckpoint, error),
) (dueBatchPage, error) {
	if parent == nil || parent.Err() != nil {
		return dueBatchPage{}, errDueUnavailable
	}
	ctx, cancel := context.WithTimeout(parent, dueQueryBudget)
	defer cancel()
	input := &dynamodb.QueryInput{
		TableName: &table, ConsistentRead: aws.Bool(true), ScanIndexForward: aws.Bool(true), Limit: aws.Int32(int32(p.limit)),
		KeyConditionExpression:    aws.String("#pk = :pk AND #sk <= :upper"),
		ProjectionExpression:      aws.String("#pk, #sk, #id, #rev"),
		ExpressionAttributeNames:  map[string]string{"#pk": "pk", "#sk": "sk", "#id": "message_id", "#rev": fields.revision},
		ExpressionAttributeValues: map[string]types.AttributeValue{":pk": str(p.partition), ":upper": str(p.upper)},
	}
	expectedFields := 4
	if fields.schema != "" {
		expectedFields++
		input.ExpressionAttributeNames["#schema"] = "schema"
		input.ProjectionExpression = aws.String("#pk, #sk, #id, #rev, #schema")
	}
	if fields.audienceBound {
		expectedFields++
		input.ExpressionAttributeNames["#aud"] = "audience_revision"
		input.ProjectionExpression = aws.String(aws.ToString(input.ProjectionExpression) + ", #aud")
	}
	if p.after != "" {
		input.ExclusiveStartKey = map[string]types.AttributeValue{"pk": str(p.partition), "sk": str(p.after)}
	}
	result, err := client.Query(ctx, input, func(o *dynamodb.Options) { o.Retryer = aws.NopRetryer{}; o.RetryMaxAttempts = 1 })
	if err != nil || ctx.Err() != nil || result == nil || len(result.Items) > p.limit {
		return dueBatchPage{}, errDueUnavailable
	}
	out := dueBatchPage{lane: p.lane, hints: make([]dueHint, 0, len(result.Items))}
	base := p
	for _, row := range result.Items {
		sk := getString(row, "sk")
		checkpoint, err := seal(base, getString(row, "pk"), sk)
		rev, ok := row[fields.revision].(*types.AttributeValueMemberN)
		if err != nil || len(row) != expectedFields || (fields.schema != "" && getString(row, "schema") != fields.schema) || !ok || rev == nil || len(rev.Value) > 20 || getString(row, "message_id") != sk[dueTimeWidth+1:] {
			return dueBatchPage{}, errDueUnavailable
		}
		n, err := strconv.ParseUint(rev.Value, 10, 64)
		if err != nil || n == 0 || strconv.FormatUint(n, 10) != rev.Value {
			return dueBatchPage{}, errDueUnavailable
		}
		id, _ := message.ParseID(sk[dueTimeWidth+1:])
		ns, _ := strconv.ParseInt(sk[:dueTimeWidth], 10, 64)
		hint := dueHint{id: id, when: time.Unix(0, ns).UTC(), revision: n}
		if fields.audienceBound {
			hint.audienceRevision = protectedReadUint(row["audience_revision"])
			if hint.audienceRevision == 0 {
				return dueBatchPage{}, errDueUnavailable
			}
		}
		out.hints = append(out.hints, hint)
		base.after = checkpoint.after
	}
	if key := result.LastEvaluatedKey; len(key) != 0 {
		// No FilterExpression: a continuation must equal the last witnessed row.
		// Without that witness, fail unavailable rather than advancing past unknown work.
		// 查询没有过滤表达式：续页必须与最后一条已观察到的记录一致；缺少证据时返回不可用。
		if len(key) != 2 || len(out.hints) == 0 || getString(key, "pk") != p.partition || getString(key, "sk") != base.after {
			return dueBatchPage{}, errDueUnavailable
		}
		c, err := seal(p, p.partition, base.after)
		if err != nil {
			return dueBatchPage{}, errDueUnavailable
		}
		out.continuation = &c
	}
	return out, nil
}
