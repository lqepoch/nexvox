package dynamo

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"strconv"
)

const legacyWriterFenceSchema = "nexvox-route-writer-v1"
const legacyWriterProfile = "legacy-v1"

type legacyWriteFence struct {
	route channel.WorldChannelKey
	epoch uint32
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
	r.legacyFence = &legacyWriteFence{route, epoch}
	return r, nil
}

func (f legacyWriteFence) key() map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": str("TENANT#" + f.route.Tenant().String() + "#HISTORY-WRITER#WORLD#" + f.route.World().String() + "#CHANNEL#" + f.route.Channel().String()),
		"sk": str("ROUTE-WRITER"),
	}
}

func (f legacyWriteFence) condition(table string) types.TransactWriteItem {
	return types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
		TableName: &table, Key: f.key(),
		ConditionExpression:      aws.String("#s = :s AND #t = :t AND #w = :w AND #c = :c AND #p = :p AND #e = :e"),
		ExpressionAttributeNames: map[string]string{"#s": "schema", "#t": "tenant", "#w": "world", "#c": "channel", "#p": "write_profile", "#e": "writer_epoch"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":s": str(legacyWriterFenceSchema), ":t": str(f.route.Tenant().String()), ":w": str(f.route.World().String()),
			":c": str(f.route.Channel().String()), ":p": str(legacyWriterProfile), ":e": number(int64(f.epoch)),
		},
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureNone,
	}}
}

func (f legacyWriteFence) writeToken(old string) string {
	return hash("nexvox-fenced-legacy-write-v1", old, getString(f.key(), "pk"), legacyWriterProfile, strconv.FormatUint(uint64(f.epoch), 10))[:36]
}
