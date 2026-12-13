package dynamo

import (
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const protectedWorldDueSchema = "nexvox-protected-world-due-v1"

// protectedWorldDueMarker is an advisory index entry, never a claim or an authorization.
// protectedWorldDueMarker 是辅助索引条目，不是认领或授权。
func protectedWorldDueMarker(route channel.WorldChannelKey, id message.ID, accepted time.Time, revision uint64) (map[string]types.AttributeValue, error) {
	ns, err := dueNanos(accepted)
	if err != nil || !route.Valid() || id.String() == "" || revision == 0 {
		return nil, ErrInvalid
	}
	t, w, c := route.Tenant().String(), route.World().String(), route.Channel().String()
	scope := hash(protectedWorldDueSchema, t, w, c)
	// Use versioned, stable lanes; these partitions are distinct from ordinary due work.
	// 使用带版本的稳定分片；这些分区与普通到期任务完全隔离。
	shard := hash(protectedWorldDueSchema, scope, id.String())[0:1]
	key := fmt.Sprintf("%019d#%s", ns, id.String())
	return map[string]types.AttributeValue{
		"pk": str("TENANT#" + t + "#PROTECTED-DUE#1#" + scope + "#" + shard),
		"sk": str(key), "schema": str(protectedWorldDueSchema),
		"message_id": str(id.String()), "send_grant_revision": protectedUint(revision),
	}, nil
}

// settleProtectedWorldDue removes only the exact advisory row alongside broker confirmation.
// An absent row permits old, unindexed intents to drain; it does not establish repair coverage.
// settleProtectedWorldDue 仅在中间件确认事务中删除确切的辅助索引行。
// 缺失索引不阻止旧意图完成，但也不构成修复覆盖证据。
func settleProtectedWorldDue(table string, marker map[string]types.AttributeValue) types.TransactWriteItem {
	return types.TransactWriteItem{Delete: &types.Delete{
		TableName: &table, Key: map[string]types.AttributeValue{"pk": marker["pk"], "sk": marker["sk"]},
		ConditionExpression: aws.String("attribute_not_exists(#pk) OR (#schema = :schema AND #id = :id AND #rev = :rev)"),
		ExpressionAttributeNames: map[string]string{
			"#pk": "pk", "#schema": "schema", "#id": "message_id", "#rev": "send_grant_revision",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":schema": marker["schema"], ":id": marker["message_id"], ":rev": marker["send_grant_revision"],
		},
	}}
}
