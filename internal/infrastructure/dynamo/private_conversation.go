package dynamo

import (
	"crypto/rand"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

const (
	privatePairMapSchema     = "nexvox-private-pair-map-v3"
	privatePairReverseSchema = "nexvox-private-pair-reverse-v2"
)

type privateLocator struct {
	id      message.ID
	create  bool
	ordinal uint64
}

type privatePairEpoch struct {
	first, second message.ID
}

func privatePairEpochFor(pair channel.PrivatePair, sender channel.PrivateParticipant, own, peer message.ID) privatePairEpoch {
	first, second := pair.Participants()
	switch sender {
	case first:
		return privatePairEpoch{first: own, second: peer}
	case second:
		return privatePairEpoch{first: peer, second: own}
	default:
		return privatePairEpoch{}
	}
}

func privateForwardKey(pair channel.PrivatePair) map[string]types.AttributeValue {
	first, second := pair.Participants()
	return map[string]types.AttributeValue{
		"pk": str("private-pair#" + hash(pair.Tenant().String(), first.Account(), second.Account())), "sk": str("v2"),
	}
}

func privateReverseKey(pair channel.PrivatePair, id message.ID) map[string]types.AttributeValue {
	return privateLocatorKey(pair.Tenant(), id)
}

func privateLocatorKey(tenant channel.TenantID, id message.ID) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": str("private-locator#" + hash(tenant.String(), id.String())), "sk": str("v2"),
	}
}

func readPrivateLocator(pair channel.PrivatePair, epoch privatePairEpoch, row map[string]types.AttributeValue) (privateLocator, error) {
	if epoch.first.String() == "" || epoch.second.String() == "" {
		return privateLocator{}, privatemessage.ErrDenied
	}
	if len(row) == 0 {
		id, err := message.ParseID("cv-" + rand.Text())
		if err != nil {
			return privateLocator{}, privatemessage.ErrUnconfirmed
		}
		return privateLocator{id: id, create: true}, nil
	}
	first, second := pair.Participants()
	id, err := message.ParseID(getString(row, "locator"))
	ordinal := protectedReadUint(row["accepted_ordinal"])
	if err != nil || ordinal == 0 || len(row) != 10 || !protectedExactKey(row, privateForwardKey(pair)) ||
		getString(row, "schema") != privatePairMapSchema || getString(row, "tenant") != pair.Tenant().String() ||
		getString(row, "first") != first.Account() || getString(row, "second") != second.Account() ||
		getString(row, "first_incarnation") != epoch.first.String() || getString(row, "second_incarnation") != epoch.second.String() {
		return privateLocator{}, privatemessage.ErrDenied
	}
	return privateLocator{id: id, ordinal: ordinal}, nil
}

func privateLocatorWrites(table string, pair channel.PrivatePair, epoch privatePairEpoch, locator privateLocator, advance bool) []types.TransactWriteItem {
	first, second := pair.Participants()
	items := make([]types.TransactWriteItem, 0, 2)
	entries := [...]struct {
		key    map[string]types.AttributeValue
		schema string
	}{{privateForwardKey(pair), privatePairMapSchema}, {privateReverseKey(pair, locator.id), privatePairReverseSchema}}
	for i, entry := range entries {
		t, a, b, id := str(pair.Tenant().String()), str(first.Account()), str(second.Account()), str(locator.id.String())
		if locator.create {
			row := entry.key
			row["schema"], row["tenant"], row["first"], row["second"], row["locator"] = str(entry.schema), t, a, b, id
			row["first_incarnation"], row["second_incarnation"] = str(epoch.first.String()), str(epoch.second.String())
			if i == 0 {
				row["accepted_ordinal"] = protectedUint(1)
			}
			items = append(items, privateSendCreate(table, row))
			continue
		}
		const exact = "#s=:s AND #t=:t AND #a=:a AND #b=:b AND #id=:id AND #ai=:ai AND #bi=:bi"
		names := map[string]string{"#s": "schema", "#t": "tenant", "#a": "first", "#b": "second", "#id": "locator", "#ai": "first_incarnation", "#bi": "second_incarnation"}
		values := map[string]types.AttributeValue{":s": str(entry.schema), ":t": t, ":a": a, ":b": b, ":id": id, ":ai": str(epoch.first.String()), ":bi": str(epoch.second.String())}
		if i == 0 && advance {
			names["#ord"], values[":old"], values[":next"] = "accepted_ordinal", protectedUint(locator.ordinal), protectedUint(locator.ordinal+1)
			items = append(items, types.TransactWriteItem{Update: &types.Update{TableName: &table, Key: entry.key,
				ConditionExpression: aws.String(exact + " AND #ord=:old"), UpdateExpression: aws.String("SET #ord=:next"),
				ExpressionAttributeNames: names, ExpressionAttributeValues: values,
			}})
			continue
		}
		items = append(items, types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{TableName: &table, Key: entry.key,
			ConditionExpression: aws.String(exact), ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		}})
	}
	return items
}
