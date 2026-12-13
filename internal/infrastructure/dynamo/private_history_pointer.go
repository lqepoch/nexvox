package dynamo

import (
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const privateHistoryPointerSchema = "nexvox-private-history-pointer-v1"

// A pointer is a route to one immutable body, not a permission or delivery record.
// 该指针仅通往一个不可变的消息正文，不代表权限或投递记录。
type privateHistoryPointer struct {
	viewer      channel.PrivateParticipant
	incarnation message.ID
	locator     message.ID
	messageID   message.ID
	messageKey  string
	ordinal     uint64
}

func (a *privateSendAttempt) privateHistoryViews(ordinal uint64, id, locator message.ID) [2]privateHistoryPointer {
	scope := a.req.Scope
	bodyKey := recipientPrivateMessageKey(scope.Peer, id)
	return [2]privateHistoryPointer{
		{viewer: scope.Actor, incarnation: a.anchor.incarnation, locator: locator, messageID: id, messageKey: bodyKey, ordinal: ordinal},
		{viewer: scope.Peer, incarnation: a.peer.alias.incarnation, locator: locator, messageID: id, messageKey: bodyKey, ordinal: ordinal},
	}
}

func (p privateHistoryPointer) key() map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": str("private-history#" + hash(p.viewer.Tenant().String(), p.viewer.Account(), p.incarnation.String(), p.locator.String())),
		"sk": str(fmt.Sprintf("%020d", p.ordinal)),
	}
}

func (p privateHistoryPointer) row(block [2]uint64) map[string]types.AttributeValue {
	row := p.key()
	row["schema"], row["tenant"], row["viewer"], row["viewer_incarnation"] = str(privateHistoryPointerSchema), str(p.viewer.Tenant().String()), str(p.viewer.Account()), str(p.incarnation.String())
	row["locator"], row["message_id"], row["message_key"], row["ordinal"] = str(p.locator.String()), str(p.messageID.String()), str(p.messageKey), protectedUint(p.ordinal)
	row["first_block_revision"], row["second_block_revision"] = protectedUint(block[0]), protectedUint(block[1])
	return row
}

func (p privateHistoryPointer) condition(table string) types.TransactWriteItem {
	return types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
		TableName: &table, Key: p.key(),
		ConditionExpression:      aws.String("#s=:s AND #t=:t AND #v=:v AND #vi=:vi AND #l=:l AND #m=:m AND #k=:k AND #o=:o"),
		ExpressionAttributeNames: map[string]string{"#s": "schema", "#t": "tenant", "#v": "viewer", "#vi": "viewer_incarnation", "#l": "locator", "#m": "message_id", "#k": "message_key", "#o": "ordinal"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":s": str(privateHistoryPointerSchema), ":t": str(p.viewer.Tenant().String()), ":v": str(p.viewer.Account()),
			":vi": str(p.incarnation.String()), ":l": str(p.locator.String()), ":m": str(p.messageID.String()), ":k": str(p.messageKey), ":o": protectedUint(p.ordinal)},
	}}
}
