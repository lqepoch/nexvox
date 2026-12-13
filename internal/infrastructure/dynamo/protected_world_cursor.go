package dynamo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

const protectedWorldCursorSchema = "nexvox-protected-world-shard-cursor-v1"

// RestoreCheckpoint opts one fresh verified reader into durable cursor storage.
// It reads only the paired authority table, never the consumed message table.
// RestoreCheckpoint 让一个全新的已验证读取器显式启用持久检查点。
// 它只读取配对的权威数据表，从不读取所消费的消息表。
func (w *ProtectedWorldShard) RestoreCheckpoint(ctx context.Context) (string, error) {
	if w == nil || w.appender == nil || w.appender.client == nil || ctx == nil || w.started || w.durable || w.leased != nil || w.after != "" || w.iterator != "" {
		return "", ErrInvalid
	}
	bounded, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	key := w.cursorKey()
	out, err := w.appender.client.GetItem(bounded, &dynamodb.GetItemInput{
		TableName: &w.appender.authority, Key: key, ConsistentRead: aws.Bool(true),
	}, singleAttempt)
	if err != nil || out == nil || !protectedCursorLive(bounded) {
		return "", ErrUnknown
	}
	if len(out.Item) != 0 {
		item := out.Item
		sequence := getString(item, "sequence")
		if len(item) != 9 || !protectedExactKey(item, key) || !validProtectedSequence(sequence) ||
			getString(item, "schema") != protectedWorldCursorSchema || getString(item, "arn") != w.streamARN ||
			getString(item, "shard") != w.shardID || getString(item, "tenant") != w.route.Tenant().String() ||
			getString(item, "world") != w.route.World().String() || getString(item, "channel") != w.route.Channel().String() {
			return "", ErrInvalidWorldWake
		}
		w.after = sequence
	}
	w.durable = true
	return w.after, nil
}

func (w *ProtectedWorldShard) cursorKey() map[string]types.AttributeValue {
	tenant := w.route.Tenant().String()
	hash := sha256.Sum256([]byte(strings.Join([]string{
		protectedWorldCursorSchema, w.streamARN, w.shardID, tenant, w.route.World().String(), w.route.Channel().String(),
	}, "\x00")))
	return map[string]types.AttributeValue{"pk": str("TENANT#" + tenant + "#PROTECTED-WORLD-CURSOR#" + hex.EncodeToString(hash[:])), "sk": str("CURSOR")}
}

func (w *ProtectedWorldShard) advanceCheckpoint(ctx context.Context, prior, next string) error {
	if !validProtectedSequence(next) || prior != "" && (!validProtectedSequence(prior) || !protectedSequenceAfter(next, prior)) {
		return ErrInvalidWorldWake
	}
	bounded, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	if !protectedCursorLive(bounded) {
		return ErrUnknown
	}
	row := w.cursorKey()
	row["schema"], row["arn"], row["shard"], row["sequence"] = str(protectedWorldCursorSchema), str(w.streamARN), str(w.shardID), str(next)
	row["tenant"], row["world"], row["channel"] = str(w.route.Tenant().String()), str(w.route.World().String()), str(w.route.Channel().String())
	put := &types.Put{TableName: &w.appender.authority, Item: row, ConditionExpression: aws.String("attribute_not_exists(pk)")}
	if prior != "" {
		put.ConditionExpression = aws.String("#seq = :prior AND #schema = :schema AND #arn = :arn AND #shard = :shard AND #tenant = :tenant AND #world = :world AND #channel = :channel")
		put.ExpressionAttributeNames = map[string]string{
			"#seq": "sequence", "#schema": "schema", "#arn": "arn", "#shard": "shard", "#tenant": "tenant", "#world": "world", "#channel": "channel",
		}
		put.ExpressionAttributeValues = map[string]types.AttributeValue{
			":prior": str(prior), ":schema": row["schema"], ":arn": row["arn"], ":shard": row["shard"],
			":tenant": row["tenant"], ":world": row["world"], ":channel": row["channel"],
		}
	}
	out, err := w.appender.client.TransactWriteItems(bounded, &dynamodb.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{{Put: put}},
	}, singleAttempt)
	if err != nil || out == nil || !protectedCursorLive(bounded) {
		return ErrUnknown
	}
	return nil
}

func protectedCursorLive(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	return ok && ctx.Err() == nil && time.Now().Before(deadline)
}
