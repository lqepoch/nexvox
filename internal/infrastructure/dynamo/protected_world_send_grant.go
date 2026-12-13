package dynamo

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const protectedWorldSendGrantSchema = "nexvox-protected-world-send-v1"

type protectedWorldSendGrant struct {
	route    channel.WorldChannelKey
	revision uint64
}

func protectedWorldSendGrantKey(route channel.WorldChannelKey) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": protectedS("world-send#" + hash(route.Tenant().String(), route.World().String(), route.Channel().String())),
		"sk": protectedS("v1"),
	}
}

func readProtectedWorldSendGrant(row map[string]types.AttributeValue, route channel.WorldChannelKey) (protectedWorldSendGrant, error) {
	if len(row) == 0 {
		return protectedWorldSendGrant{}, identity.ErrUnauthenticated
	}
	enabled, ok := row["public_send"].(*types.AttributeValueMemberBOOL)
	revision := protectedReadUint(row["revision"])
	if len(row) != 8 || !protectedExactKey(row, protectedWorldSendGrantKey(route)) ||
		protectedText(row["schema"]) != protectedWorldSendGrantSchema ||
		protectedText(row["tenant"]) != route.Tenant().String() ||
		protectedText(row["world"]) != route.World().String() ||
		protectedText(row["channel"]) != route.Channel().String() ||
		revision == 0 || !ok || enabled == nil {
		return protectedWorldSendGrant{}, ErrUnknown
	}
	if !enabled.Value {
		return protectedWorldSendGrant{}, identity.ErrUnauthenticated
	}
	return protectedWorldSendGrant{route: route, revision: revision}, nil
}

func (g protectedWorldSendGrant) condition(table string) types.TransactWriteItem {
	return types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
		TableName:                &table,
		Key:                      protectedWorldSendGrantKey(g.route),
		ConditionExpression:      aws.String("#s = :s AND #t = :t AND #w = :w AND #c = :c AND #r = :r AND #e = :e"),
		ExpressionAttributeNames: map[string]string{"#s": "schema", "#t": "tenant", "#w": "world", "#c": "channel", "#r": "revision", "#e": "public_send"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":s": protectedS(protectedWorldSendGrantSchema), ":t": protectedS(g.route.Tenant().String()), ":w": protectedS(g.route.World().String()),
			":c": protectedS(g.route.Channel().String()), ":r": protectedUint(g.revision), ":e": &types.AttributeValueMemberBOOL{Value: true},
		},
	}}
}
