package dynamo

import (
	"strconv"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const maxHistoryPointerBytes = 2048

// PlanHistoryPointerPut builds the distinct, conditional fourth put for an
// already eligible shared route. Feed it the exact accepted envelope supplied
// to the three existing append items, using the same table. It performs no IO,
// proves neither eligibility nor persistence, and must not run a separate put.
// PlanHistoryPointerPut 为已经符合条件的共享路由构造独立且有条件的第四条写入。
// 必须使用与现有三条写入一致的原始已接收消息和表。它不执行 IO，不证明资格或持久化，
// 不得作为独立写入执行。
//
// A same-intent replay resolves against the existing receipt, not a new
// envelope candidate. A future caller must version the transport token
// with the transaction shape while keeping logical receipt intent unchanged.
// 同一意图的重放应查询现有回执，不使用新消息候选。未来调用方必须对事务形状的传输令牌
// 进行版本化，同时保持逻辑回执意图不变。
func PlanHistoryPointerPut(table string, layout HistoryLayout, scope channel.WorldChannelKey, epoch uint32, accepted message.Envelope) (types.TransactWriteItem, error) {
	if !validTable(table) || !layout.valid() || !scope.Valid() || scope != layout.Route || epoch != layout.Epoch ||
		accepted.ID().String() == "" || len(accepted.Body()) > maxBodyBytes || !utf8.ValidString(accepted.Body()) {
		return types.TransactWriteItem{}, ErrHistoryPlan
	}
	key, err := layout.Key(accepted.AcceptedAt(), accepted.ID())
	if err != nil {
		return types.TransactWriteItem{}, err
	}
	fields := map[string]types.AttributeValue{
		"pk": str(key.PartitionKey), "sk": str(key.SortKey), "schema": str(historyPointerSchema),
		"tenant": str(scope.Tenant().String()), "world": str(scope.World().String()), "channel": str(scope.Channel().String()),
		"message_id": str(accepted.ID().String()), "accepted_at": str(accepted.AcceptedAt().UTC().Format(historyUTCTime)),
		"layout_epoch": &types.AttributeValueMemberN{Value: strconv.FormatUint(uint64(epoch), 10)},
	}
	if layout.AudienceRevision != 0 {
		fields["schema"] = str(protectedHistoryPointerSchema)
		fields["audience_revision"] = protectedUint(layout.AudienceRevision)
	}
	// Conservative attribute-name and scalar representation budget; this is
	// not a billing-size estimate and does not include the message body.
	// 保守预算包含字段名和标量表示；不用于计费估算，不包含消息正文。
	sz := 0
	for name, field := range fields {
		sz += len(name) + 16
		switch f := field.(type) {
		case *types.AttributeValueMemberS:
			sz += len(f.Value)
		case *types.AttributeValueMemberN:
			sz += len(f.Value)
		default:
			return types.TransactWriteItem{}, ErrHistoryPlan
		}
	}
	if sz > maxHistoryPointerBytes {
		return types.TransactWriteItem{}, ErrHistoryPlan
	}
	condition := "attribute_not_exists(#pk)"
	return types.TransactWriteItem{Put: &types.Put{
		TableName: &table, Item: fields, ConditionExpression: &condition, ExpressionAttributeNames: map[string]string{"#pk": "pk"},
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureNone,
	}}, nil
}
