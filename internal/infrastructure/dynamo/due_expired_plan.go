package dynamo

import (
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// planScheduledV2Expire plans either a reclaimed lease or terminal exhaustion
// of the final expired attempt. An authenticated supervisor must verify the known
// job and transaction outcome; now is not an independently verified commit clock.
// planScheduledV2Expire 规划重新认领租约，或将最后一次已过期尝试置为耗尽。
// 可信监督程序必须核验确切任务及事务结果；now 不是独立核验的提交时钟。
func planScheduledV2Expire(p *duePlanner, table string, c dueConfig, f scheduledRetryFence, now time.Time,
	owner string, duration time.Duration) (*dynamodb.TransactWriteItemsInput, error) {
	if p == nil || !validTable(table) || !f.route.Valid() || c.tenant != f.route.Tenant() ||
		f.id.String() == "" || !validID(f.owner) || f.generation < 1 || f.generation > maxLeaseAttempts ||
		f.revision <= uint64(f.generation) || f.revision == ^uint64(0) || now.Before(f.expires) {
		return nil, errDuePlan
	}
	nsNow, e1 := timestamp(now)
	nsOld, e2 := timestamp(f.expires)
	if e1 != nil || e2 != nil {
		return nil, errDuePlan
	}
	next := f.revision + 1
	exhausted := f.generation == maxLeaseAttempts
	var markerAfter *dueMarkerPosition
	var nsNext int64
	if exhausted {
		if owner != "" || duration != 0 {
			return nil, errDuePlan
		}
	} else {
		if !validID(owner) || duration <= 0 || duration > maxLeaseDuration {
			return nil, errDuePlan
		}
		at := now.Add(duration)
		var err error
		nsNext, err = timestamp(at)
		if err != nil {
			return nil, errDuePlan
		}
		markerAfter = &dueMarkerPosition{at, next}
	}
	markers, err := planDueMarkerTransition(p, table, c, f.id, &dueMarkerPosition{f.expires, f.revision}, markerAfter)
	if err != nil {
		return nil, err
	}
	shard := p.shard(c, f.id)
	pk, _ := OutboxLayoutV2.address(f.route.Tenant(), f.id)
	const compare = outboxIdentity + " AND #world = :world AND #channel = :channel AND #state = :leased" +
		" AND #owner = :owner AND #generation = :generation AND #expires = :expires AND #expires <= :now" +
		" AND #rev = :rev AND #version = :version AND #shards = :shards AND #shard = :shard"
	names := map[string]string{
		"#schema": "schema", "#tenant": "tenant", "#message": "message_id", "#world": "world", "#channel": "channel", "#state": "state",
		"#owner": "lease_owner", "#generation": "lease_generation", "#expires": "lease_expires_ns", "#due": "lease_due_ns",
		"#rev": dueMarkerRevisionField, "#version": "schedule_version", "#shards": "schedule_shards", "#shard": "schedule_shard",
	}
	values := map[string]types.AttributeValue{
		":schema": str(scheduledV2Schema), ":tenant": str(f.route.Tenant().String()), ":message": str(f.id.String()),
		":world": str(f.route.World().String()), ":channel": str(f.route.Channel().String()), ":leased": str("leased"),
		":owner": str(f.owner), ":generation": number(f.generation), ":expires": number(nsOld), ":now": number(nsNow),
		":rev": dueMarkerRevision(f.revision), ":version": dueMarkerRevision(uint64(c.version)),
		":shards": dueMarkerRevision(uint64(c.shards)), ":shard": dueMarkerRevision(uint64(shard)), ":next": dueMarkerRevision(next),
	}
	update := "SET #state = :target, #rev = :next REMOVE #owner, #expires, #due"
	if exhausted {
		values[":target"] = str("exhausted")
	} else {
		update = "SET #owner = :newowner, #expires = :newexpire, #generation = :newgen, #rev = :next REMOVE #due"
		values[":newowner"], values[":newexpire"], values[":newgen"] = str(owner), number(nsNext), number(f.generation+1)
	}
	job := types.TransactWriteItem{Update: &types.Update{
		TableName: &table, Key: map[string]types.AttributeValue{"pk": str(pk), "sk": str(outboxSK)},
		ConditionExpression: aws.String(compare), UpdateExpression: aws.String(update), ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureNone,
	}}
	token := hash("nexvox-v2-due-expire-v1", table, pk, f.route.World().String(), f.route.Channel().String(), f.owner, owner,
		strconv.FormatInt(f.generation, 10), strconv.FormatUint(f.revision, 10), duePK(dueLane{c, shard}),
		strconv.Itoa(int(c.shards)), strconv.FormatInt(nsOld, 10), strconv.FormatInt(nsNow, 10), strconv.FormatInt(nsNext, 10))[:32]
	return &dynamodb.TransactWriteItemsInput{ClientRequestToken: &token, TransactItems: append([]types.TransactWriteItem{job}, markers...)}, nil
}
