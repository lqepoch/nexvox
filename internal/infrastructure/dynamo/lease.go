package dynamo

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const (
	maxLeaseAttempts = 8
	maxLeaseDuration = time.Minute
	maxRetryDelay    = 5 * time.Minute

	outboxIdentity = "#schema = :schema AND #tenant = :tenant AND #message = :message"
	claimIf        = outboxIdentity + " AND (attribute_not_exists(#generation) OR #generation < :max)" +
		" AND ((#state = :pending AND (attribute_not_exists(#due) OR #due <= :now)) OR (#state = :leased AND #expires <= :now))"
	claimUpdate = "SET #state = :leased, #owner = :owner, #expires = :expires, #generation = if_not_exists(#generation, :zero) + :one REMOVE #due"
	finishIf    = outboxIdentity + " AND #state = :leased AND #owner = :owner AND #generation = :generation AND #expires = :expires AND #expires > :now"
	exhaustIf   = outboxIdentity + " AND #state = :leased AND #generation = :max AND #expires <= :now"
	finalUpdate = "SET #state = :target REMOVE #owner, #expires, #due"
	retryUpdate = "SET #state = :target, #due = :due REMOVE #owner, #expires"
)

var (
	// ErrNotClaimable is intentionally shared by missing, not-due, or terminal jobs.
	// ErrNotClaimable 有意合并缺失、未到期及终态任务。
	ErrNotClaimable = errors.New("DynamoDB outbox job not claimable")
	// ErrLeaseLost means the supplied lease cannot change the current record.
	// ErrLeaseLost 表示给定租约无权变更当前记录。
	ErrLeaseLost = errors.New("DynamoDB outbox lease lost")
)

// LeaseClient is the point-update seam. It exposes no query, scan, or credentials.
// LeaseClient 是单键更新接口，不暴露查询、扫描或凭据。
type LeaseClient interface {
	UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
}

var _ LeaseClient = (*dynamodb.Client)(nil)

// LeaseRepository changes known outbox records created by Repository.Append.
// This adapter does not discover jobs, fetch bodies, or generate delivery receipts.
// LeaseRepository 变更 Repository.Append 已创建的已知发件箱记录，不负责发现任务、
// 读取正文或生成送达回执。
type LeaseRepository struct {
	client LeaseClient
	table  string
	layout OutboxLayout
	now    func() time.Time
	last   atomic.Int64
}

// Lease is an opaque claim fence bound to its issuing repository and generation.
// Lease 是绑定到签发仓库及代次的不透明租约凭证。
type Lease struct {
	issuer     *LeaseRepository
	route      channel.WorldChannelKey
	id         message.ID
	owner      string
	generation int64
	expires    time.Time
	accepted   time.Time
}

// Route returns the canonical channel recorded in the outbox item.
// Route 返回发件箱记录中的规范频道。
func (l Lease) Route() channel.WorldChannelKey { return l.route }

// MessageID returns the stable domain identity, not a broker cursor.
// MessageID 返回稳定的领域标识，而不是消息代理游标。
func (l Lease) MessageID() message.ID { return l.id }

// Generation is the number of claims made so far, including this one.
// Generation 是截至本次的认领次数。
func (l Lease) Generation() int64 { return l.generation }

// ExpiresAt returns the lease's exact exclusive UTC deadline.
// ExpiresAt 返回不含边界的精确 UTC 租约截止时间。
func (l Lease) ExpiresAt() time.Time { return l.expires }

// AcceptedAt returns the original message acceptance timestamp.
// AcceptedAt 返回原始消息的接收时刻。
func (l Lease) AcceptedAt() time.Time { return l.accepted }

// NewLeaseRepository requires a preconfigured client, table, and trusted UTC
// clock. Clock reads must be prompt and concurrent-safe; deployers must bound
// clock skew across workers. DynamoDB evaluates supplied timestamps, not its own clock.
// NewLeaseRepository 要求预配置客户端、表名及可信 UTC 时钟。时钟读取须迅速且并发安全；
// 部署方必须限制不同工作进程间的时钟偏差。DynamoDB 比较传入时刻，而非自身时钟。
func NewLeaseRepository(client LeaseClient, table string, now func() time.Time) (*LeaseRepository, error) {
	return NewLeaseRepositoryWithLayout(client, table, now, OutboxLayoutV1)
}

// NewLeaseRepositoryWithLayout binds known-key lease operations to one layout.
// It does not fall back to another keyspace, discover jobs, or read message bodies.
// NewLeaseRepositoryWithLayout 将单键租约操作绑定到一种布局，不回退到其他键空间，
// 不搜索任务，也不读取消息正文。
func NewLeaseRepositoryWithLayout(client LeaseClient, table string, now func() time.Time, layout OutboxLayout) (*LeaseRepository, error) {
	if client == nil || !validTable(table) || now == nil || !layout.valid() {
		return nil, ErrInvalid
	}
	return &LeaseRepository{client: client, table: table, layout: layout, now: now}, nil
}

// Claim conditionally leases a single due or expired known record. An ambiguous
// write returns no lease; an applied but unconfirmed claim expires normally.
// Claim 以条件写入认领一条已知到期或租约已过期的记录。写入结果不明确时不返回租约；
// 已生效但未确认的认领将正常到期。
func (r *LeaseRepository) Claim(ctx context.Context, tenant channel.TenantID, id message.ID, owner string, duration time.Duration) (Lease, error) {
	if !validLeaseKey(ctx, tenant, id) || !validID(owner) || duration <= 0 || duration > maxLeaseDuration {
		return Lease{}, ErrInvalid
	}
	now, err := r.clock()
	if err != nil {
		return Lease{}, err
	}
	expiry, err := timestamp(now.Add(duration))
	if err != nil {
		return Lease{}, err
	}
	in := r.knownItem(tenant, id, now)
	in.ConditionExpression, in.UpdateExpression = leaseString(claimIf), leaseString(claimUpdate)
	in.ReturnValues = types.ReturnValueAllNew
	in.ExpressionAttributeNames["#due"] = "lease_due_ns"
	values := in.ExpressionAttributeValues
	values[":pending"], values[":owner"], values[":expires"] = str("pending"), str(owner), number(expiry)
	values[":zero"], values[":one"], values[":max"] = number(0), number(1), number(maxLeaseAttempts)

	out, err := r.update(ctx, in, min(requestBudget, duration), ErrNotClaimable, true)
	if err != nil {
		return Lease{}, err
	}
	latest, err := r.clock()
	if err != nil || !latest.Before(time.Unix(0, expiry)) {
		return Lease{}, ErrUnknown
	}
	return r.readLease(out.Attributes, tenant, id, owner, expiry)
}

// Acknowledge records the worker's successful broker acknowledgment, not
// client delivery. It accepts only the currently held, unexpired fence.
// Acknowledge 记录工作进程获得的代理发布确认，不代表客户端收到。
// 仅接受当前持有且未过期的租约凭证。
func (r *LeaseRepository) Acknowledge(ctx context.Context, l Lease) error {
	return r.finish(ctx, l, 0)
}

// Retry delays the next attempt, or exhausts the row on its final attempt.
// Retry 延后下一次尝试；若已是最后一次，则将记录设为重试耗尽。
func (r *LeaseRepository) Retry(ctx context.Context, l Lease, delay time.Duration) error {
	if delay <= 0 || delay > maxRetryDelay {
		return ErrInvalid
	}
	return r.finish(ctx, l, delay)
}

// ExhaustExpired terminalizes a known final-attempt crash after its lease
// expires. It neither discovers candidates nor modifies active work.
// ExhaustExpired 在最后一次认领因崩溃并过期后终结指定记录，不搜索候选任务，也不变更正在执行的工作。
func (r *LeaseRepository) ExhaustExpired(ctx context.Context, tenant channel.TenantID, id message.ID) error {
	if !validLeaseKey(ctx, tenant, id) {
		return ErrInvalid
	}
	now, err := r.clock()
	if err != nil {
		return err
	}
	in := r.knownItem(tenant, id, now)
	in.ConditionExpression, in.UpdateExpression = leaseString(exhaustIf), leaseString(finalUpdate)
	in.ExpressionAttributeNames["#due"] = "lease_due_ns"
	in.ExpressionAttributeValues[":max"], in.ExpressionAttributeValues[":target"] = number(maxLeaseAttempts), str("exhausted")
	_, err = r.update(ctx, in, requestBudget, ErrNotClaimable, false)
	return err
}

func (r *LeaseRepository) finish(ctx context.Context, l Lease, delay time.Duration) error {
	if ctx == nil {
		return ErrInvalid
	}
	if l.issuer != r || !l.route.Valid() || l.id.String() == "" ||
		l.generation <= 0 || l.generation > maxLeaseAttempts {
		return ErrLeaseLost
	}
	now, err := r.clock()
	if err != nil {
		return err
	}
	remain := l.expires.Sub(now)
	if remain <= 0 {
		return ErrLeaseLost
	}
	in := r.knownItem(l.route.Tenant(), l.id, now)
	in.ConditionExpression, in.UpdateExpression = leaseString(finishIf), leaseString(finalUpdate)
	in.ExpressionAttributeNames["#due"] = "lease_due_ns"
	values := in.ExpressionAttributeValues
	values[":owner"], values[":generation"], values[":expires"] = str(l.owner), number(l.generation), number(l.expires.UnixNano())
	switch {
	case delay == 0:
		values[":target"] = str("published")
	case l.generation == maxLeaseAttempts:
		values[":target"] = str("exhausted")
	default:
		due, err := timestamp(now.Add(delay))
		if err != nil {
			return err
		}
		in.UpdateExpression = leaseString(retryUpdate)
		values[":target"], values[":due"] = str("pending"), number(due)
	}
	_, err = r.update(ctx, in, min(requestBudget, remain), ErrLeaseLost, false)
	return err
}

func (r *LeaseRepository) update(ctx context.Context, in *dynamodb.UpdateItemInput, budget time.Duration, conditionalErr error, attributes bool) (*dynamodb.UpdateItemOutput, error) {
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out, err := r.client.UpdateItem(ctx, in, singleAttempt)
	if cause := ctx.Err(); cause != nil {
		return nil, unknown(cause)
	}
	var rejected *types.ConditionalCheckFailedException
	switch {
	case errors.As(err, &rejected):
		return nil, conditionalErr
	case err != nil || out == nil || (attributes && len(out.Attributes) == 0):
		return nil, ErrUnknown
	default:
		return out, nil
	}
}

func (r *LeaseRepository) knownItem(tenant channel.TenantID, id message.ID, now time.Time) *dynamodb.UpdateItemInput {
	pk, schema := r.layout.address(tenant, id)
	return &dynamodb.UpdateItemInput{
		TableName: &r.table,
		Key:       map[string]types.AttributeValue{"pk": str(pk), "sk": str(outboxSK)},
		ExpressionAttributeNames: map[string]string{
			"#schema": "schema", "#tenant": "tenant", "#message": "message_id", "#state": "state",
			"#owner": "lease_owner", "#generation": "lease_generation", "#expires": "lease_expires_ns",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":schema": str(schema), ":tenant": str(tenant.String()), ":message": str(id.String()),
			":leased": str("leased"), ":now": number(now.UnixNano()),
		},
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureNone,
	}
}

func (r *LeaseRepository) readLease(row map[string]types.AttributeValue, tenant channel.TenantID, id message.ID, owner string, expiry int64) (Lease, error) {
	pk, schema := r.layout.address(tenant, id)
	if r.layout == OutboxLayoutV2 && !validV2OutboxMetadata(row) {
		return Lease{}, ErrCorrupt
	}
	generation, err := readNumber(row, "lease_generation")
	exp, expErr := readNumber(row, "lease_expires_ns")
	world, worldErr := channel.ParseWorldID(getString(row, "world"))
	topic, topicErr := channel.ParseChannelID(getString(row, "channel"))
	accepted, acceptedErr := time.Parse(time.RFC3339Nano, getString(row, "accepted_at"))
	if err != nil || expErr != nil || worldErr != nil || topicErr != nil || acceptedErr != nil || accepted.IsZero() ||
		generation <= 0 || generation > maxLeaseAttempts || exp != expiry ||
		getString(row, "pk") != pk || getString(row, "sk") != outboxSK ||
		getString(row, "tenant") != tenant.String() || getString(row, "message_id") != id.String() ||
		getString(row, "schema") != schema || getString(row, "state") != "leased" ||
		getString(row, "lease_owner") != owner {
		return Lease{}, ErrCorrupt
	}
	route, err := channel.NewWorldChannelKey(tenant, world, topic)
	if err != nil {
		return Lease{}, ErrCorrupt
	}
	return Lease{issuer: r, route: route, id: id, owner: owner, generation: generation,
		expires: time.Unix(0, expiry).UTC(), accepted: accepted.UTC()}, nil
}

func (r *LeaseRepository) clock() (time.Time, error) {
	if r.now == nil {
		return time.Time{}, ErrInvalid
	}
	n, err := timestamp(r.now())
	if err != nil {
		return time.Time{}, err
	}
	// Local clock rollback cannot revive a lease already observed as expired.
	// 本地时钟回拨不能使已被观察为过期的租约重新有效。
	for {
		seen := r.last.Load()
		if n <= seen || r.last.CompareAndSwap(seen, n) {
			return time.Unix(0, max(n, seen)).UTC(), nil
		}
	}
}

func timestamp(t time.Time) (int64, error) {
	n := t.UnixNano()
	if n <= 0 || !time.Unix(0, n).Equal(t) {
		return 0, ErrInvalid
	}
	return n, nil
}

func validLeaseKey(ctx context.Context, tenant channel.TenantID, id message.ID) bool {
	return ctx != nil && tenant.String() != "" && id.String() != ""
}

func number(n int64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(n, 10)}
}

func readNumber(row map[string]types.AttributeValue, field string) (int64, error) {
	v, ok := row[field].(*types.AttributeValueMemberN)
	if !ok || v == nil {
		return 0, ErrCorrupt
	}
	return strconv.ParseInt(v.Value, 10, 64)
}

func leaseString(s string) *string { return &s }
