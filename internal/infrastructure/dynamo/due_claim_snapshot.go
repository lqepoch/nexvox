package dynamo

import (
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// planScheduledV2ClaimFromSnapshot bridges a validated due hint and a supplied
// exact-key pending job snapshot. The caller must independently authorize the
// route and source; this performs no read and does not prove freshness. The
// resulting atomic request compares the acceptance time, state/lease fields and marker
// revision at the two keys; it does not compare every observed field.
// planScheduledV2ClaimFromSnapshot 将已校验的到期提示与给定的精确键待处理任务快照关联。
// 调用方须独立授权路由及来源；此处不读取数据，也不证明快照仍然最新。原子请求仍比较两条记录，
// 用于防范读写并发变化；它比较接收时刻、预期状态、租约字段和提示版本，而非快照中的所有字段。
func planScheduledV2ClaimFromSnapshot(
	p *duePlanner, table string, lane dueLane, route channel.WorldChannelKey, hint dueHint,
	row map[string]types.AttributeValue, owner string, now time.Time, duration time.Duration,
) (*dynamodb.TransactWriteItemsInput, error) {
	if p == nil || !route.Valid() || route.Tenant() != lane.config.tenant || hint.revision == 0 ||
		hint.id.String() == "" || len(row) < 14 || len(row) > 15 {
		return nil, errDuePlan
	}
	expectedLane, _, err := p.markerKey(lane.config, hint.id, hint.when)
	if err != nil || expectedLane != lane {
		return nil, errDuePlan
	}
	pk, _ := OutboxLayoutV2.address(route.Tenant(), hint.id)
	if getString(row, "pk") != pk || getString(row, "sk") != outboxSK ||
		getString(row, "schema") != scheduledV2Schema || getString(row, "state") != "pending" ||
		getString(row, "tenant") != route.Tenant().String() || getString(row, "world") != route.World().String() ||
		getString(row, "channel") != route.Channel().String() || getString(row, "message_id") != hint.id.String() {
		return nil, errDuePlan
	}
	accepted := getString(row, "accepted_at")
	if len(accepted) < len("2000-01-01T00:00:00Z") || len(accepted) > len("2000-01-01T00:00:00.000000000Z") {
		return nil, errDuePlan
	}
	at, err := time.Parse(time.RFC3339Nano, accepted)
	if err != nil || accepted != at.UTC().Format(time.RFC3339Nano) {
		return nil, errDuePlan
	}
	if _, err := dueNanos(at); err != nil {
		return nil, errDuePlan
	}
	due, _ := dueNanos(hint.when)
	if !dueSnapshotNumber(row, "lease_due_ns", uint64(due)) ||
		!dueSnapshotNumber(row, dueMarkerRevisionField, hint.revision) ||
		!dueSnapshotNumber(row, "schedule_version", uint64(lane.config.version)) ||
		!dueSnapshotNumber(row, "schedule_shards", uint64(lane.config.shards)) ||
		!dueSnapshotNumber(row, "schedule_shard", uint64(lane.shard)) {
		return nil, errDuePlan
	}
	var generation int64
	if attr, present := row["lease_generation"]; present {
		g, ok := attr.(*types.AttributeValueMemberN)
		if !ok || g == nil || len(row) != 15 || len(g.Value) > 20 {
			return nil, errDuePlan
		}
		n, err := strconv.ParseInt(g.Value, 10, 64)
		if err != nil || n < 1 || n >= maxLeaseAttempts || g.Value != strconv.FormatInt(n, 10) {
			return nil, errDuePlan
		}
		// Under this scheduled schema, revision starts at 1. Every claim or
		// reclaim adds one revision and generation; at most one retry per
		// generation adds only a revision, and pending requires at least one.
		// The validated attempt cap makes both arithmetic bounds safe.
		// 在该调度模式下，版本从 1 开始。认领或重新认领同时递增版本及代次；
		// 每个代次最多一次重试只递增版本，回到待处理至少需要重试一次。
		// 已校验的尝试次数上限保证两组运算均不会溢出。
		gen := uint64(n)
		if hint.revision < gen+2 || hint.revision > 2*gen+1 {
			return nil, errDuePlan
		}
		// A retry uses the existing writer's clock contract; its due time
		// need not be later than the immutable acceptance time.
		// 重试遵循现有写入器的时钟约束；到期时刻不必晚于不可变的接收时刻。
		generation = n
	} else if len(row) != 14 || hint.revision != 1 || !hint.when.Equal(at) {
		return nil, errDuePlan
	}
	return planScheduledV2PendingClaim(p, table, lane.config, scheduledPending{route, hint.id, hint.when, generation, hint.revision}, owner, now, duration, accepted)
}

func dueSnapshotNumber(row map[string]types.AttributeValue, key string, expected uint64) bool {
	n, ok := row[key].(*types.AttributeValueMemberN)
	return ok && n != nil && n.Value == strconv.FormatUint(expected, 10)
}
