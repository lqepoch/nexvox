package dynamo

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"strconv"
)

const legacyWriterFenceSchema = "nexvox-route-writer-v1"
const legacyWriterProfile = "legacy-v1"
const indexedWriterProfile = "history-v1"

type routeWriteFence struct {
	route   channel.WorldChannelKey
	epoch   uint32
	history *HistoryLayout
}

// NewFencedLegacyRepository pins a trusted exact route and positive legacy
// writer epoch. It neither owns the fence lifecycle nor authorizes any actor.
// NewFencedLegacyRepository 固定可信的确切路由和正数旧版写入代次，不管理栅栏生命周期或授予权限。
// Only an explicitly selected fixture uses it today. This does not establish
// coverage or block legacy processes that have not selected the fence.
// 目前仅显式选用的测试夹具调用此构造器；它不确立历史覆盖，也无法限制未选用栅栏的旧进程。
func NewFencedLegacyRepository(client Client, table string, route channel.WorldChannelKey, epoch uint32) (*Repository, error) {
	if !route.Valid() || epoch == 0 {
		return nil, ErrInvalid
	}
	r, err := NewRepository(client, table)
	if err != nil {
		return nil, err
	}
	r.writeFence = &routeWriteFence{route: route, epoch: epoch}
	return r, nil
}

func (f routeWriteFence) key() map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": str("TENANT#" + f.route.Tenant().String() + "#HISTORY-WRITER#WORLD#" + f.route.World().String() + "#CHANNEL#" + f.route.Channel().String()),
		"sk": str("ROUTE-WRITER"),
	}
}

// NewFencedWorldHistoryRepository requires one trusted, immutable World layout
// with a positive epoch. It does not mount writers or establish history coverage.
// NewFencedWorldHistoryRepository 要求可信且不可变、代次为正的世界布局。
// 本构造器不挂载写入方，也不确立历史覆盖范围。
func NewFencedWorldHistoryRepository(client Client, table string, layout HistoryLayout) (*Repository, error) {
	if !layout.valid() {
		return nil, ErrInvalid
	}
	r, err := NewRepository(client, table)
	if err != nil {
		return nil, err
	}
	r.writeFence = &routeWriteFence{route: layout.Route, epoch: layout.Epoch, history: &layout}
	return r, nil
}

func (f routeWriteFence) condition(table string) types.TransactWriteItem {
	names := map[string]string{"#s": "schema", "#t": "tenant", "#w": "world", "#c": "channel", "#p": "write_profile", "#e": "writer_epoch"}
	values := map[string]types.AttributeValue{
		":s": str(legacyWriterFenceSchema), ":t": str(f.route.Tenant().String()), ":w": str(f.route.World().String()),
		":c": str(f.route.Channel().String()), ":p": str(legacyWriterProfile), ":e": number(int64(f.epoch)),
	}
	condition := "#s = :s AND #t = :t AND #w = :w AND #c = :c AND #p = :p AND #e = :e"
	if f.history != nil {
		// The same epoch must also pin the exact sharding shape.
		// 同一代次还须固定确切的分片布局。
		condition += " AND #sh = :sh"
		names["#sh"] = "history_shards"
		values[":p"], values[":sh"] = str(indexedWriterProfile), number(int64(f.history.Shards))
	}
	return types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
		TableName: &table, Key: f.key(),
		ConditionExpression: aws.String(condition), ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureNone,
	}}
}

func (f routeWriteFence) writeToken(old string) string {
	return hash("nexvox-fenced-legacy-write-v1", old, getString(f.key(), "pk"), legacyWriterProfile, strconv.FormatUint(uint64(f.epoch), 10))[:36]
}

func (f routeWriteFence) historyWriteToken(old string, pointer map[string]types.AttributeValue) string {
	return hash("nexvox-fenced-history-write-v1", old, getString(f.key(), "pk"), indexedWriterProfile,
		strconv.FormatUint(uint64(f.epoch), 10), strconv.FormatUint(uint64(f.history.Shards), 10),
		getString(pointer, "pk"), getString(pointer, "sk"))[:36]
}
