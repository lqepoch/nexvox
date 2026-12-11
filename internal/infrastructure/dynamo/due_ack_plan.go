package dynamo

import (
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// planScheduledV2Acknowledge plans one leased-to-published transaction.
// A future caller must authenticate the worker and verify a successful broker
// acknowledgment first. This does not prove client delivery, live lease,
// transaction commit, or policy authority. The supplied clock is not commit time.
// planScheduledV2Acknowledge 规划一次已租用到已发布的事务。未来调用方必须先认证
// 工作进程并核验代理发布成功的确认。本规划不证明客户端送达、租约实时有效、
// 事务提交或策略权限；传入的时刻不代表服务商提交时刻。
func planScheduledV2Acknowledge(p *duePlanner, table string, c dueConfig, f scheduledRetryFence, now time.Time) (*dynamodb.TransactWriteItemsInput, error) {
	return planScheduledV2LiveFinish(p, table, c, f, now, scheduledFinishPublished)
}

// planScheduledV2FinalFailure plans exhaustion only for a known unsuccessful
// broker operation on the last still-live attempt. A future caller must prove
// that outcome and reconcile the transaction before reporting exhaustion. This
// builder does not verify a broker failure witness. Do not call it on timeout,
// cancellation or an otherwise ambiguous broker result.
// planScheduledV2FinalFailure 仅规划最后一次有效租约内明确失败的代理操作。
// 未来调用方必须证实该结果并核对事务，方可报告耗尽。本构建器不核验代理失败凭证。
// 超时、取消或代理结果不明确时不得调用。
func planScheduledV2FinalFailure(p *duePlanner, table string, c dueConfig, f scheduledRetryFence, now time.Time) (*dynamodb.TransactWriteItemsInput, error) {
	return planScheduledV2LiveFinish(p, table, c, f, now, scheduledFinishExhausted)
}

type scheduledFinishTarget uint8

const (
	scheduledFinishPublished scheduledFinishTarget = iota + 1
	scheduledFinishExhausted
)

func planScheduledV2LiveFinish(p *duePlanner, table string, c dueConfig, f scheduledRetryFence, now time.Time, target scheduledFinishTarget) (*dynamodb.TransactWriteItemsInput, error) {
	var state, tokenDomain string
	switch target {
	case scheduledFinishPublished:
		state, tokenDomain = "published", "nexvox-v2-due-ack-v1"
	case scheduledFinishExhausted:
		if f.generation != maxLeaseAttempts {
			return nil, errDuePlan
		}
		state, tokenDomain = "exhausted", "nexvox-v2-due-live-exhaust-v1"
	default:
		return nil, errDuePlan
	}
	if p == nil || !validTable(table) || !f.route.Valid() || c.tenant != f.route.Tenant() ||
		f.id.String() == "" || !validID(f.owner) || f.generation < 1 || f.generation > maxLeaseAttempts ||
		f.revision <= uint64(f.generation) || f.revision == ^uint64(0) ||
		!now.Before(f.expires) || f.expires.Sub(now) > maxLeaseDuration {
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
	marker, err := planDueMarkerTransition(p, table, c, f.id, &dueMarkerPosition{f.expires, f.revision}, nil)
	if err != nil {
		return nil, err
	}
	shard := p.shard(c, f.id)
	pk, _ := OutboxLayoutV2.address(f.route.Tenant(), f.id)
	const compare = finishIf +
		" AND #world = :world AND #channel = :channel AND #rev = :rev" +
		" AND #version = :version AND #shards = :shards AND #shard = :shard"
	const update = "SET #state = :target, #rev = :next REMOVE #owner, #expires, #due"
	names := map[string]string{
		"#schema": "schema", "#tenant": "tenant", "#message": "message_id", "#state": "state",
		"#owner": "lease_owner", "#generation": "lease_generation", "#expires": "lease_expires_ns", "#due": "lease_due_ns",
		"#world": "world", "#channel": "channel", "#rev": dueMarkerRevisionField,
		"#version": "schedule_version", "#shards": "schedule_shards", "#shard": "schedule_shard",
	}
	values := map[string]types.AttributeValue{
		":schema": str(scheduledV2Schema), ":tenant": str(f.route.Tenant().String()), ":message": str(f.id.String()),
		":leased": str("leased"), ":owner": str(f.owner), ":generation": number(f.generation), ":expires": number(nsExpiry),
		":now": number(nsNow), ":world": str(f.route.World().String()), ":channel": str(f.route.Channel().String()),
		":rev": dueMarkerRevision(f.revision), ":version": dueMarkerRevision(uint64(c.version)),
		":shards": dueMarkerRevision(uint64(c.shards)), ":shard": dueMarkerRevision(uint64(shard)),
		":target": str(state), ":next": dueMarkerRevision(f.revision + 1),
	}
	job := types.TransactWriteItem{Update: &types.Update{
		TableName: &table, Key: map[string]types.AttributeValue{"pk": str(pk), "sk": str(outboxSK)},
		ConditionExpression: aws.String(compare), UpdateExpression: aws.String(update),
		ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureNone,
	}}
	token := hash(tokenDomain, table, pk, f.route.World().String(), f.route.Channel().String(), f.owner,
		strconv.FormatInt(f.generation, 10), strconv.FormatUint(f.revision, 10), duePK(dueLane{c, shard}),
		strconv.Itoa(int(c.shards)), strconv.FormatInt(nsExpiry, 10), strconv.FormatInt(nsNow, 10))[:32]
	return &dynamodb.TransactWriteItemsInput{ClientRequestToken: &token, TransactItems: []types.TransactWriteItem{job, marker[0]}}, nil
}
