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

// scheduledPending describes candidate state, not proof that the worker may claim it.
// scheduledPending 描述候选状态，不证明工作进程具有认领权限。
type scheduledPending struct {
	route      channel.WorldChannelKey
	id         message.ID
	due        time.Time
	generation int64
	revision   uint64
}

// planScheduledV2Claim only builds a pending-to-leased transaction. Owner and
// clock are provided by a future authenticated supervisor, not a provider
// commit timestamp. Success must be reconciled before issuing a fresh lease.
// planScheduledV2Claim 只构造待处理到已租用的事务。所有者和时钟由未来经过认证
// 的监督程序提供，不代表服务商提交时刻。签发新租约前必须核对事务结果。
func planScheduledV2Claim(
	p *duePlanner, table string, c dueConfig, f scheduledPending, owner string, now time.Time, duration time.Duration,
) (*dynamodb.TransactWriteItemsInput, error) {
	return planScheduledV2PendingClaim(p, table, c, f, owner, now, duration, "")
}

// The snapshot caller passes the exact canonical acceptance time from its validated row.
// 快照调用方传入经过校验的数据项中的确切规范接收时刻。
func planScheduledV2PendingClaim(
	p *duePlanner, table string, c dueConfig, f scheduledPending, owner string, now time.Time, duration time.Duration, accepted string,
) (*dynamodb.TransactWriteItemsInput, error) {
	if p == nil || !validTable(table) || !f.route.Valid() || c.tenant != f.route.Tenant() ||
		f.id.String() == "" || !validID(owner) || f.generation < 0 || f.generation >= maxLeaseAttempts ||
		f.revision <= uint64(f.generation) || f.revision == ^uint64(0) ||
		(f.generation == 0 && f.revision != 1) || duration <= 0 || duration > maxLeaseDuration || f.due.After(now) {
		return nil, errDuePlan
	}
	nsNow, err := timestamp(now)
	if err != nil {
		return nil, errDuePlan
	}
	expiry := now.Add(duration)
	nsExpiry, err := timestamp(expiry)
	if err != nil {
		return nil, errDuePlan
	}
	// The initial due-time codec accepts exactly Unix epoch (zero), unlike
	// the separate worker clock and expiry bounds.
	// 初始到期编解码接受 Unix 零时刻；工作进程时钟和到期边界则另行限制。
	nsDue, err := dueNanos(f.due)
	if err != nil {
		return nil, errDuePlan
	}
	next := f.revision + 1
	markers, err := planDueMarkerTransition(p, table, c, f.id, &dueMarkerPosition{f.due, f.revision}, &dueMarkerPosition{expiry, next})
	if err != nil || len(markers) != 2 {
		return nil, errDuePlan
	}
	pk, _ := OutboxLayoutV2.address(f.route.Tenant(), f.id)
	shard := p.shard(c, f.id)
	compare := outboxIdentity + " AND #world = :world AND #channel = :channel AND #state = :pending" +
		" AND #rev = :rev AND #version = :version AND #shards = :shards AND #shard = :shard" +
		" AND #due = :due AND #due <= :now AND attribute_not_exists(#owner) AND attribute_not_exists(#expires)"
	const update = "SET #state = :leased, #owner = :owner, #expires = :expires, #generation = :newgen, #rev = :next REMOVE #due"
	names := map[string]string{
		"#schema": "schema", "#tenant": "tenant", "#message": "message_id", "#state": "state", "#world": "world", "#channel": "channel",
		"#rev": dueMarkerRevisionField, "#generation": "lease_generation", "#owner": "lease_owner", "#expires": "lease_expires_ns",
		"#due": "lease_due_ns", "#version": "schedule_version", "#shards": "schedule_shards", "#shard": "schedule_shard",
	}
	values := map[string]types.AttributeValue{
		":schema": str(scheduledV2Schema), ":tenant": str(f.route.Tenant().String()), ":message": str(f.id.String()),
		":world": str(f.route.World().String()), ":channel": str(f.route.Channel().String()), ":pending": str("pending"),
		":rev": dueMarkerRevision(f.revision), ":version": dueMarkerRevision(uint64(c.version)),
		":shards": dueMarkerRevision(uint64(c.shards)), ":shard": dueMarkerRevision(uint64(shard)),
		":due": number(nsDue), ":now": number(nsNow), ":leased": str("leased"), ":owner": str(owner), ":expires": number(nsExpiry),
		":newgen": number(f.generation + 1), ":next": dueMarkerRevision(next),
	}
	if f.generation == 0 {
		compare += " AND attribute_not_exists(#generation)"
	} else {
		compare += " AND #generation = :oldgen"
		values[":oldgen"] = number(f.generation)
	}
	if accepted != "" {
		compare += " AND #accepted = :accepted"
		names["#accepted"] = "accepted_at"
		values[":accepted"] = str(accepted)
	}
	items := []types.TransactWriteItem{{Update: &types.Update{
		TableName: &table, Key: map[string]types.AttributeValue{"pk": str(pk), "sk": str(outboxSK)},
		ConditionExpression: aws.String(compare), UpdateExpression: aws.String(update),
		ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureNone,
	}}}
	items = append(items, markers...)
	parts := []string{"nexvox-v2-due-claim-v1", table, pk, f.route.World().String(), f.route.Channel().String(), owner,
		strconv.FormatInt(f.generation, 10), strconv.FormatUint(f.revision, 10), duePK(dueLane{c, shard}),
		strconv.Itoa(int(c.shards)), strconv.FormatInt(nsDue, 10), strconv.FormatInt(nsNow, 10), strconv.FormatInt(nsExpiry, 10)}
	if accepted != "" {
		parts[0] = "nexvox-v2-due-claim-snapshot-v1"
		parts = append(parts, accepted)
	}
	token := hash(parts...)[:32]
	return &dynamodb.TransactWriteItemsInput{ClientRequestToken: &token, TransactItems: items}, nil
}
