package dynamo

import (
	"strconv"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// The legacy V2 worker must not mutate a job outside a marker transaction.
// It checks schema equality before writing, so these pending rows use a
// distinct proposed schema within the same isolated V2 OUTBOX namespace.
// 旧版 V2 工作进程不得在调度事务之外修改任务。旧版在写入前检查模式相等，
// 因此这些待处理记录在同一隔离的 V2 发件箱命名空间内使用不同候选模式。
const scheduledV2Schema = "nexvox-outbox-v2-due-v1"

// planScheduledV2Append constructs a proposed atomic first accept, not a
// runtime writer. Never use without the matching scheduled worker transitions.
// Logical retries remain receipt-based, not transaction-token-based.
// planScheduledV2Append 构造候选的原子首次接收请求，不执行运行时写入。
// 不得脱离配套的带调度状态迁移使用；逻辑重试仍以回执为准，而非事务令牌。
func planScheduledV2Append(
	p *duePlanner, table string, c dueConfig, route channel.WorldChannelKey, actor, idempotencyKey string, e message.Envelope,
) (*dynamodb.TransactWriteItemsInput, error) {
	body := e.Body()
	accepted, err := e.AcceptedAt().MarshalText()
	if p == nil || !validTable(table) || !route.Valid() || c.tenant != route.Tenant() ||
		!validID(actor) || !validID(idempotencyKey) || e.ID().String() == "" || e.AcceptedAt().IsZero() ||
		err != nil || len(body) > maxBodyBytes || !utf8.ValidString(body) {
		return nil, errDuePlan
	}
	const initialRevision = 1
	marker, err := planDueMarkerTransition(p, table, c, e.ID(), nil, &dueMarkerPosition{e.AcceptedAt(), initialRevision})
	if err != nil {
		return nil, err
	}
	shard := p.shard(c, e.ID())
	tenant, world, topic := route.Tenant().String(), route.World().String(), route.Channel().String()
	id, at := e.ID().String(), string(accepted)
	messagePK := messagePartitionKey(route.Tenant(), e.ID())
	outboxPK, _ := OutboxLayoutV2.address(route.Tenant(), e.ID())
	receiptPK := "TENANT#" + tenant + "#SEND#" + hash(actor, idempotencyKey)
	intent := hash(schemaVersion, tenant, world, topic, body)
	msg := item(messagePK, messageSK, tenant, world, topic, id, at)
	msg["body"] = str(body)
	receipt := item(receiptPK, receiptSK, tenant, world, topic, id, at)
	receipt["intent"], receipt["body_hash"] = str(intent), str(hash(body))

	job := item(outboxPK, outboxSK, tenant, world, topic, id, at)
	job["schema"], job["state"] = str(scheduledV2Schema), str("pending")
	job[dueMarkerRevisionField] = dueMarkerRevision(initialRevision)
	job["schedule_version"] = dueMarkerRevision(uint64(c.version))
	job["schedule_shards"] = dueMarkerRevision(uint64(c.shards))
	job["schedule_shard"] = dueMarkerRevision(uint64(shard))
	job["lease_due_ns"] = number(e.AcceptedAt().UnixNano()) // Marker planning already checked this range.

	// Bind the distinct physical request shape independently of the original receipt.
	// 独立绑定不同的物理事务形状，不改变原始回执。
	m := marker[0].Put.Item
	token := hash(scheduledV2Schema, table, receiptPK, messagePK, outboxPK, getString(m, "pk"), getString(m, "sk"),
		strconv.Itoa(int(c.shards)), intent, at)[:32]
	writer := Repository{table: table}
	tx := []types.TransactWriteItem{writer.put(msg), writer.put(job), writer.put(receipt), marker[0]}
	return &dynamodb.TransactWriteItemsInput{ClientRequestToken: &token, TransactItems: tx}, nil
}
