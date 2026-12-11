package dynamo

import (
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// scheduledRetryFence is a proposed worker's observed exact lease; not an
// authorization token. An apply path must authenticate the worker and bound
// execution to the remaining lease. This planner never performs that apply.
// scheduledRetryFence 是候选工作进程观察到的确切租约，不是授权令牌。
// 执行路径必须认证工作进程并受租约剩余时间约束。本规划器不执行该操作。
type scheduledRetryFence struct {
	route      channel.WorldChannelKey
	id         message.ID
	owner      string
	generation int64
	revision   uint64
	expires    time.Time
}

// planScheduledV2Retry covers only the nonterminal leased-to-pending
// transition. The source marker must be at lease expiry, not the old due time.
// planScheduledV2Retry 仅规划非终态的已租用到待处理迁移。源提示必须位于租约
// 到期时刻，而不是此前的待处理时间。
func planScheduledV2Retry(p *duePlanner, table string, c dueConfig, f scheduledRetryFence, now time.Time, delay time.Duration) (*dynamodb.TransactWriteItemsInput, error) {
	if p == nil || !validTable(table) || !f.route.Valid() || c.tenant != f.route.Tenant() ||
		f.id.String() == "" || !validID(f.owner) || f.generation < 1 || f.generation >= maxLeaseAttempts ||
		f.revision <= uint64(f.generation) || f.revision == ^uint64(0) ||
		delay <= 0 || delay > maxRetryDelay || !now.Before(f.expires) || f.expires.Sub(now) > maxLeaseDuration {
		return nil, errDuePlan
	}
	nsNow, err := timestamp(now)
	if err != nil {
		return nil, errDuePlan
	}
	nsExpiry, err := timestamp(f.expires)
	if err != nil {
		return nil, errDuePlan
	}
	due := now.Add(delay)
	nsDue, err := timestamp(due)
	if err != nil {
		return nil, errDuePlan
	}
	next := f.revision + 1
	marker, err := planDueMarkerTransition(p, table, c, f.id, &dueMarkerPosition{f.expires, f.revision}, &dueMarkerPosition{due, next})
	if err != nil {
		return nil, err
	}
	pk, _ := OutboxLayoutV2.address(f.route.Tenant(), f.id)
	const compare = finishIf +
		" AND #world = :world AND #channel = :channel AND #rev = :rev" +
		" AND #version = :version AND #shards = :shards AND #shard = :shard"
	const update = "SET #state = :target, #due = :due, #rev = :next REMOVE #owner, #expires"
	names := map[string]string{
		"#schema": "schema", "#tenant": "tenant", "#message": "message_id", "#state": "state",
		"#owner": "lease_owner", "#generation": "lease_generation", "#expires": "lease_expires_ns", "#due": "lease_due_ns",
		"#world": "world", "#channel": "channel", "#rev": dueMarkerRevisionField,
		"#version": "schedule_version", "#shards": "schedule_shards", "#shard": "schedule_shard",
	}
	shard := p.shard(c, f.id)
	values := map[string]types.AttributeValue{
		":schema": str(scheduledV2Schema), ":tenant": str(f.route.Tenant().String()), ":message": str(f.id.String()),
		":leased": str("leased"), ":owner": str(f.owner), ":generation": number(f.generation), ":expires": number(nsExpiry),
		":now": number(nsNow), ":world": str(f.route.World().String()), ":channel": str(f.route.Channel().String()),
		":rev": dueMarkerRevision(f.revision), ":version": dueMarkerRevision(uint64(c.version)),
		":shards": dueMarkerRevision(uint64(c.shards)), ":shard": dueMarkerRevision(uint64(shard)),
		":target": str("pending"), ":due": number(nsDue), ":next": dueMarkerRevision(next),
	}
	items := []types.TransactWriteItem{{Update: &types.Update{
		TableName: &table, Key: map[string]types.AttributeValue{"pk": str(pk), "sk": str(outboxSK)},
		ConditionExpression: aws.String(compare), UpdateExpression: aws.String(update),
		ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureNone,
	}}}
	items = append(items, marker...)
	// Identical wire requests get identical tokens; changing the timestamp
	// condition is a distinct attempt, not an SDK token replay.
	// 完全相同的请求使用同一令牌；变更时间条件属于不同尝试，不是 SDK 令牌重放。
	token := hash("nexvox-v2-due-retry-v1", table, pk, f.route.World().String(), f.route.Channel().String(), f.owner,
		strconv.FormatInt(f.generation, 10), strconv.FormatUint(f.revision, 10), duePK(dueLane{c, shard}),
		strconv.Itoa(int(c.shards)), strconv.FormatInt(nsExpiry, 10), strconv.FormatInt(nsNow, 10), strconv.FormatInt(nsDue, 10))[:32]
	return &dynamodb.TransactWriteItemsInput{ClientRequestToken: &token, TransactItems: items}, nil
}
