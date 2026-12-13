package dynamo

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// WorldGrantAction separates independently provisioned World permissions.
// WorldGrantAction 区分独立配置的世界频道权限。
type WorldGrantAction uint8

const (
	// WorldGrantSubscribe authorizes a new subscription, not delivery or send.
	// WorldGrantSubscribe 授予新订阅，不授予投递或发送权限。
	WorldGrantSubscribe WorldGrantAction = iota + 1
	// WorldGrantSend authorizes only the route fence for message acceptance.
	// WorldGrantSend 仅授权消息接收事务的路由栅栏。
	WorldGrantSend
	// WorldGrantHistory permits scoped historical visibility, not a live subscription.
	// WorldGrantHistory 仅允许有界历史可见性，不授予实时订阅权限。
	WorldGrantHistory
)

type worldGrantWriter interface {
	PutItem(context.Context, *dynamodb.PutItemInput, ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
}

// ProtectedWorldGrantOwner can change only one preselected world route and action.
// ProtectedWorldGrantOwner 仅能变更预先选定的一项世界频道路由及操作。
type ProtectedWorldGrantOwner struct {
	table  string
	route  channel.WorldChannelKey
	action WorldGrantAction
	client worldGrantWriter
}

// NewProtectedWorldGrantOwner takes an independently authorized operator client, not a player credential.
// NewProtectedWorldGrantOwner 使用独立授权的运营方客户端，不接收玩家凭据。
func NewProtectedWorldGrantOwner(table string, route channel.WorldChannelKey, action WorldGrantAction, client worldGrantWriter) (*ProtectedWorldGrantOwner, error) {
	if !validSessionAuthorityTable(table) || !route.Valid() || client == nil || (action != WorldGrantSubscribe && action != WorldGrantSend && action != WorldGrantHistory) {
		return nil, ErrInvalid
	}
	return &ProtectedWorldGrantOwner{table: table, route: route, action: action, client: client}, nil
}

// Set changes the grant only at the supplied revision; zero creates an absent grant at revision one.
// Set 仅在给定版本匹配时变更授权；零表示在授权不存在时创建版本一。
// An unknown response does not confirm the write and must not be blindly retried.
// 不确定的响应不确认写入，也不得盲目重试。
func (o *ProtectedWorldGrantOwner) Set(ctx context.Context, expected uint64, enabled bool) (uint64, error) {
	if o == nil || ctx == nil || expected == math.MaxUint64 {
		return 0, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, requestBudget)
	defer cancel()
	deadline, _ := ctx.Deadline()
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return 0, ErrUnknown
	}
	row := protectedWorldSubscriptionKey(o.route)
	schema, permission := protectedWorldSubscriptionSchema, "public_live"
	switch o.action {
	case WorldGrantSend:
		row = protectedWorldSendGrantKey(o.route)
		schema, permission = protectedWorldSendGrantSchema, "public_send"
	case WorldGrantHistory:
		row = protectedWorldHistoryGrantKey(o.route)
		schema, permission = protectedWorldHistoryGrantSchema, "allow_history"
	}
	next := expected + 1
	row["schema"] = protectedS(schema)
	row["tenant"] = protectedS(o.route.Tenant().String())
	row["world"] = protectedS(o.route.World().String())
	row["channel"] = protectedS(o.route.Channel().String())
	row["revision"] = protectedUint(next)
	row[permission] = &types.AttributeValueMemberBOOL{Value: enabled}

	input := &dynamodb.PutItemInput{TableName: &o.table, Item: row}
	if expected == 0 {
		input.ConditionExpression = aws.String("attribute_not_exists(#pk)")
		input.ExpressionAttributeNames = map[string]string{"#pk": "pk"}
	} else {
		input.ConditionExpression = aws.String("#schema = :schema AND #t = :t AND #w = :w AND #c = :c AND #r = :r AND attribute_type(#e, :bool)")
		input.ExpressionAttributeNames = map[string]string{"#schema": "schema", "#t": "tenant", "#w": "world", "#c": "channel", "#r": "revision", "#e": permission}
		input.ExpressionAttributeValues = map[string]types.AttributeValue{
			":schema": row["schema"], ":t": row["tenant"], ":w": row["world"], ":c": row["channel"], ":r": protectedUint(expected), ":bool": protectedS("BOOL"),
		}
	}
	result, err := o.client.PutItem(ctx, input, singleAttempt)
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return 0, ErrUnknown
	}
	var conflict *types.ConditionalCheckFailedException
	if errors.As(err, &conflict) {
		return 0, ErrConflict
	}
	if err != nil || result == nil {
		return 0, ErrUnknown
	}
	return next, nil
}
