package dynamo

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const (
	protectedAudienceMessageSchema = "nexvox-protected-world-message-audience-v1"
	protectedAudienceOutboxSchema  = "nexvox-protected-world-outbox-audience-v1"
	protectedAudienceReceiptSchema = "nexvox-protected-world-receipt-audience-v1"
)

// A World audience fence pins who could see an accepted intent independently of its send grant.
// 世界频道接收方栅栏独立于发送授权，用于固定哪些受众可见已接收的意图。
type protectedWorldAudienceFence struct {
	route    channel.WorldChannelKey
	revision uint64
}

func (f protectedWorldAudienceFence) condition(table string) types.TransactWriteItem {
	return types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
		TableName: &table, Key: protectedWorldSubscriptionKey(f.route),
		ConditionExpression: aws.String("#s = :s AND #t = :t AND #w = :w AND #c = :c AND #r = :r AND #e = :e"),
		ExpressionAttributeNames: map[string]string{
			"#s": "schema", "#t": "tenant", "#w": "world", "#c": "channel", "#r": "revision", "#e": "public_live",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":s": protectedS(protectedWorldSubscriptionSchema), ":t": protectedS(f.route.Tenant().String()),
			":w": protectedS(f.route.World().String()), ":c": protectedS(f.route.Channel().String()),
			":r": protectedUint(f.revision), ":e": &types.AttributeValueMemberBOOL{Value: true},
		},
	}}
}
