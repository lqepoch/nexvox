package dynamo

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const privateBlockSchema = "nexvox-private-block-v2"

type privateBlockDirection struct {
	owner, peer channel.PrivateParticipant
	revision    uint64
}

type privateBlockFence struct {
	directions [2]privateBlockDirection
}

func privateBlockKey(owner, peer channel.PrivateParticipant) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": str("private-block#" + hash(owner.Tenant().String(), owner.Account(), peer.Account())), "sk": str("v2")}
}

// readPrivateBlockFence is only the bilateral block input, not a private send grant.
// readPrivateBlockFence 仅是双边屏蔽的输入，不是私信发送授权。
func readPrivateBlockFence(ctx context.Context, client SessionAuthorityClient, table string, pair channel.PrivatePair) (privateBlockFence, error) {
	var empty privateBlockFence
	if ctx == nil || client == nil || !validTable(table) || !pair.Valid() {
		return empty, privatepolicy.ErrUnavailable
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	deadline, _ := ctx.Deadline()
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return empty, privatepolicy.ErrUnavailable
	}
	first, second := pair.Participants()
	keys := [2]map[string]types.AttributeValue{privateBlockKey(first, second), privateBlockKey(second, first)}
	out, err := client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
		{Get: &types.Get{TableName: &table, Key: keys[0]}},
		{Get: &types.Get{TableName: &table, Key: keys[1]}},
	}}, singleAttempt)
	if err != nil || ctx.Err() != nil || !time.Now().Before(deadline) || out == nil || len(out.Responses) != 2 {
		return empty, privatepolicy.ErrUnavailable
	}
	return decodePrivateBlockFence(pair, out.Responses)
}

func decodePrivateBlockFence(pair channel.PrivatePair, rows []types.ItemResponse) (privateBlockFence, error) {
	var empty privateBlockFence
	if !pair.Valid() || len(rows) != 2 {
		return empty, privatepolicy.ErrUnavailable
	}
	first, second := pair.Participants()
	keys := [2]map[string]types.AttributeValue{privateBlockKey(first, second), privateBlockKey(second, first)}
	fence := privateBlockFence{directions: [2]privateBlockDirection{{owner: first, peer: second}, {owner: second, peer: first}}}
	for i, row := range rows {
		d := &fence.directions[i]
		item := row.Item
		d.revision = protectedReadUint(item["revision"])
		blocked, blockOK := item["blocked"].(*types.AttributeValueMemberBOOL)
		timed, timedOK := item["timed_mute"].(*types.AttributeValueMemberBOOL)
		if len(item) != 10 || !protectedExactKey(item, keys[i]) || getString(item, "schema") != privateBlockSchema ||
			getString(item, "tenant") != d.owner.Tenant().String() || getString(item, "owner") != d.owner.Account() ||
			getString(item, "peer") != d.peer.Account() || d.revision == 0 || !blockOK || blocked == nil || !timedOK || timed == nil {
			return empty, privatepolicy.ErrUnavailable
		}
		if blocked.Value || timed.Value {
			return empty, privatepolicy.ErrConcealed
		}
		if getString(item, "profile") != "explicit-block-only" {
			return empty, privatepolicy.ErrUnavailable
		}
	}
	return fence, nil
}

func (f privateBlockFence) checks(table string) []types.TransactWriteItem {
	if !validTable(table) || f.directions[0].revision == 0 || f.directions[1].revision == 0 {
		return nil
	}
	checks := make([]types.TransactWriteItem, 0, 2)
	for _, d := range f.directions {
		checks = append(checks, types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
			TableName: &table, Key: privateBlockKey(d.owner, d.peer),
			ConditionExpression:      aws.String("#s = :s AND #t = :t AND #o = :o AND #p = :p AND #v = :v AND #b = :no AND #m = :no AND #f = :f"),
			ExpressionAttributeNames: map[string]string{"#s": "schema", "#t": "tenant", "#o": "owner", "#p": "peer", "#v": "revision", "#b": "blocked", "#m": "timed_mute", "#f": "profile"},
			ExpressionAttributeValues: map[string]types.AttributeValue{
				":s": str(privateBlockSchema), ":t": str(d.owner.Tenant().String()), ":o": str(d.owner.Account()),
				":p": str(d.peer.Account()), ":v": protectedUint(d.revision),
				":no": &types.AttributeValueMemberBOOL{Value: false}, ":f": str("explicit-block-only"),
			},
		}})
	}
	return checks
}
