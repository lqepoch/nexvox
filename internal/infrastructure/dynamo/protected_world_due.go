package dynamo

import (
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const (
	protectedWorldDueSchema    = "nexvox-protected-world-due-v1"
	protectedAudienceDueSchema = "nexvox-protected-world-due-audience-v1"
)

// protectedWorldDueMarker is an advisory index entry, never a claim or an authorization.
// protectedWorldDueMarker 是辅助索引条目，不是认领或授权。
func protectedWorldDueMarker(route channel.WorldChannelKey, id message.ID, accepted time.Time, revision uint64) (map[string]types.AttributeValue, error) {
	return newProtectedWorldDueMarker(route, id, accepted, revision, 0)
}

func newProtectedWorldDueMarker(route channel.WorldChannelKey, id message.ID, accepted time.Time, revision, audience uint64) (map[string]types.AttributeValue, error) {
	ns, err := dueNanos(accepted)
	if err != nil || !route.Valid() || id.String() == "" || revision == 0 {
		return nil, ErrInvalid
	}
	key := fmt.Sprintf("%019d#%s", ns, id.String())
	bound := audience != 0
	schema := protectedWorldDueSchema
	if bound {
		schema = protectedAudienceDueSchema
	}
	row := map[string]types.AttributeValue{
		"pk": str(protectedDuePartition(route, protectedDueLane(route, id, bound), bound)),
		"sk": str(key), "schema": str(schema),
		"message_id": str(id.String()), "send_grant_revision": protectedUint(revision),
	}
	if bound {
		row["audience_revision"] = protectedUint(audience)
	}
	return row, nil
}

// Use versioned, stable lanes; these partitions are distinct from ordinary due work.
// 使用带版本的稳定分片；这些分区与普通到期任务完全隔离。
func protectedWorldDuePartition(route channel.WorldChannelKey, lane uint8) string {
	return protectedDuePartition(route, lane, false)
}

func protectedDuePartition(route channel.WorldChannelKey, lane uint8, bound bool) string {
	namespace := "#PROTECTED-DUE#1#"
	if bound {
		namespace = "#PROTECTED-AUDIENCE-DUE#1#"
	}
	return "TENANT#" + route.Tenant().String() + namespace + protectedDueScope(route, bound) + "#" + strconv.FormatUint(uint64(lane), 16)
}

func protectedDueScope(route channel.WorldChannelKey, bound bool) string {
	schema := protectedWorldDueSchema
	if bound {
		schema = protectedAudienceDueSchema
	}
	return hash(schema, route.Tenant().String(), route.World().String(), route.Channel().String())
}

func protectedWorldDueLane(route channel.WorldChannelKey, id message.ID) uint8 {
	return protectedDueLane(route, id, false)
}

func protectedDueLane(route channel.WorldChannelKey, id message.ID, bound bool) uint8 {
	schema := protectedWorldDueSchema
	if bound {
		schema = protectedAudienceDueSchema
	}
	digit := hash(schema, protectedDueScope(route, bound), id.String())[0]
	if digit <= '9' {
		return digit - '0'
	}
	return digit - 'a' + 10
}

// settleProtectedWorldDue removes only the exact advisory row alongside broker confirmation.
// An absent row permits old, unindexed intents to drain; it does not establish repair coverage.
// settleProtectedWorldDue 仅在中间件确认事务中删除确切的辅助索引行。
// 缺失索引不阻止旧意图完成，但也不构成修复覆盖证据。
func settleProtectedWorldDue(table string, marker map[string]types.AttributeValue) types.TransactWriteItem {
	exact := "#schema = :schema AND #id = :id AND #rev = :rev"
	remove := &types.Delete{
		TableName: &table, Key: map[string]types.AttributeValue{"pk": marker["pk"], "sk": marker["sk"]},
		ExpressionAttributeNames: map[string]string{
			"#pk": "pk", "#schema": "schema", "#id": "message_id", "#rev": "send_grant_revision",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":schema": marker["schema"], ":id": marker["message_id"], ":rev": marker["send_grant_revision"],
		},
	}
	remove.ExpressionAttributeNames["#audience"] = "audience_revision"
	if audience := marker["audience_revision"]; audience != nil {
		exact += " AND #audience = :audience"
		remove.ExpressionAttributeValues[":audience"] = audience
	} else {
		exact += " AND attribute_not_exists(#audience)"
	}
	remove.ConditionExpression = aws.String("attribute_not_exists(#pk) OR (" + exact + ")")
	return types.TransactWriteItem{Delete: remove}
}
