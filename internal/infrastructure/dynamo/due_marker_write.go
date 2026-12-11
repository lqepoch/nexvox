package dynamo

import (
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/message"
)

const dueMarkerRevisionField = "schedule_revision"

// dueMarkerPosition describes the committed due/expiry timestamp and revision.
// dueMarkerPosition 描述已提交的到期或租约到期时间及调度版本。
type dueMarkerPosition struct {
	when     time.Time
	revision uint64
}

// planDueMarkerTransition builds only the marker leg of an eventual transaction.
// The caller must atomically include a distinct, conditional OUTBOX job mutation
// checked against the same marker revision and the appropriate lease fence.
// planDueMarkerTransition 只构造未来事务的提示记录部分。调用方必须在同一事务中
// 加入独立且有条件的 OUTBOX 状态变更，同时核对相同调度版本及适用的租约栅栏。
//
// One immutable planner configuration supplies tenant, version and placement
// for both keys. Cross-epoch migration or mixed transactions are not supported.
// 两个键均使用同一不可变配置确定租户、版本及分片。不支持跨代迁移或混合事务。
func planDueMarkerTransition(
	p *duePlanner, table string, scope dueConfig, id message.ID, before, after *dueMarkerPosition,
) ([]types.TransactWriteItem, error) {
	if p == nil || !validTable(table) || id.String() == "" || (before == nil && after == nil) {
		return nil, errDuePlan
	}
	if before == nil {
		if after.revision != 1 {
			return nil, errDuePlan
		}
		key, err := dueMarkerKey(p, scope, id, after.when)
		if err != nil {
			return nil, err
		}
		return []types.TransactWriteItem{dueMarkerPut(table, key, id, after.revision)}, nil
	}
	if before.revision == 0 || (after != nil && (before.revision == ^uint64(0) || after.revision != before.revision+1)) {
		return nil, errDuePlan
	}
	oldKey, err := dueMarkerKey(p, scope, id, before.when)
	if err != nil {
		return nil, err
	}
	const compare = "#pk = :pk AND #sk = :sk AND #id = :id AND #rev = :before"
	names := map[string]string{"#pk": "pk", "#sk": "sk", "#id": "message_id", "#rev": dueMarkerRevisionField}
	values := map[string]types.AttributeValue{
		":pk": oldKey["pk"], ":sk": oldKey["sk"], ":id": str(id.String()), ":before": dueMarkerRevision(before.revision),
	}
	remove := types.TransactWriteItem{Delete: &types.Delete{
		TableName: &table, Key: oldKey, ConditionExpression: aws.String(compare),
		ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureNone,
	}}
	if after == nil {
		return []types.TransactWriteItem{remove}, nil
	}
	newKey, err := dueMarkerKey(p, scope, id, after.when)
	if err != nil {
		return nil, err
	}
	if getString(oldKey, "pk") == getString(newKey, "pk") && getString(oldKey, "sk") == getString(newKey, "sk") {
		// DynamoDB forbids two transaction actions on the same key.
		// DynamoDB 禁止在同一事务中对相同键执行两个操作。
		values[":after"] = dueMarkerRevision(after.revision)
		return []types.TransactWriteItem{{Update: &types.Update{
			TableName: &table, Key: oldKey, ConditionExpression: aws.String(compare),
			UpdateExpression:         aws.String("SET #rev = :after"),
			ExpressionAttributeNames: names, ExpressionAttributeValues: values,
			ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureNone,
		}}}, nil
	}
	return []types.TransactWriteItem{remove, dueMarkerPut(table, newKey, id, after.revision)}, nil
}

func dueMarkerKey(p *duePlanner, c dueConfig, id message.ID, at time.Time) (map[string]types.AttributeValue, error) {
	l, sk, err := p.markerKey(c, id, at)
	if err != nil {
		return nil, err
	}
	return map[string]types.AttributeValue{"pk": str(duePK(l)), "sk": str(sk)}, nil
}

func dueMarkerPut(table string, key map[string]types.AttributeValue, id message.ID, rev uint64) types.TransactWriteItem {
	return types.TransactWriteItem{Put: &types.Put{
		TableName: &table,
		Item: map[string]types.AttributeValue{
			"pk": key["pk"], "sk": key["sk"], "message_id": str(id.String()), dueMarkerRevisionField: dueMarkerRevision(rev),
		},
		ConditionExpression:                 aws.String("attribute_not_exists(#pk) AND attribute_not_exists(#sk)"),
		ExpressionAttributeNames:            map[string]string{"#pk": "pk", "#sk": "sk"},
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureNone,
	}}
}

func dueMarkerRevision(n uint64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatUint(n, 10)}
}
