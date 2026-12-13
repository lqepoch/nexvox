package dynamo

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

const (
	privatePeerAliasSchema   = "nexvox-private-peer-alias-v2"
	privatePeerAccountSchema = "nexvox-private-peer-account-v2"
)

type privatePeerAlias struct {
	target      channel.PrivateParticipant
	reference   privatepolicy.PeerReference
	incarnation message.ID
	revision    uint64
}

type privateCanonicalAccount struct {
	target      channel.PrivateParticipant
	incarnation message.ID
	revision    uint64
}

type privatePeerAccount struct {
	alias   privatePeerAlias
	account privateCanonicalAccount
}

func privatePeerAliasKey(tenant channel.TenantID, ref privatepolicy.PeerReference) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": str("private-peer-alias#" + hash(tenant.String(), ref.String())), "sk": str("v2")}
}

func privatePeerAccountKey(peer channel.PrivateParticipant) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": str("private-peer-account#" + hash(peer.Tenant().String(), peer.Account())), "sk": str("v2")}
}

func readPrivatePeerAlias(target channel.PrivateParticipant, ref privatepolicy.PeerReference, row map[string]types.AttributeValue) (privatePeerAlias, error) {
	incarnation, err := message.ParseID(getString(row, "incarnation"))
	revision := protectedReadUint(row["revision"])
	if err != nil || revision == 0 || ref.String() == "" || len(row) != 9 ||
		!protectedExactKey(row, privatePeerAliasKey(target.Tenant(), ref)) ||
		getString(row, "schema") != privatePeerAliasSchema || getString(row, "tenant") != target.Tenant().String() ||
		getString(row, "reference") != ref.String() || getString(row, "account") != target.Account() || !privatePeerActive(row) {
		return privatePeerAlias{}, privatemessage.ErrDenied
	}
	return privatePeerAlias{target: target, reference: ref, incarnation: incarnation, revision: revision}, nil
}

// The recipient is an untimed canonical account, not an online or expiring player session.
// 接收者为不受会话时限约束的规范账户，不要求在线或持有会话。
func readPrivatePeerAccount(alias privatePeerAlias, row map[string]types.AttributeValue) (privatePeerAccount, error) {
	account, err := readPrivateCanonicalAccount(alias.target, alias.incarnation, row)
	return privatePeerAccount{alias: alias, account: account}, err
}

func readPrivateCanonicalAccount(peer channel.PrivateParticipant, incarnation message.ID, row map[string]types.AttributeValue) (privateCanonicalAccount, error) {
	revision := protectedReadUint(row["revision"])
	if incarnation.String() == "" || revision == 0 || len(row) != 8 || !protectedExactKey(row, privatePeerAccountKey(peer)) ||
		getString(row, "schema") != privatePeerAccountSchema || getString(row, "tenant") != peer.Tenant().String() ||
		getString(row, "account") != peer.Account() || getString(row, "incarnation") != incarnation.String() || !privatePeerActive(row) {
		return privateCanonicalAccount{}, privatemessage.ErrDenied
	}
	return privateCanonicalAccount{target: peer, incarnation: incarnation, revision: revision}, nil
}

func privatePeerActive(row map[string]types.AttributeValue) bool {
	state, ok := row["active"].(*types.AttributeValueMemberBOOL)
	return ok && state != nil && state.Value
}

func (p privatePeerAccount) conditions(table string) []types.TransactWriteItem {
	peer := p.alias.target
	names := func() map[string]string {
		return map[string]string{"#s": "schema", "#t": "tenant", "#a": "account", "#i": "incarnation", "#r": "revision", "#on": "active"}
	}
	values := func(schema string, revision uint64) map[string]types.AttributeValue {
		return map[string]types.AttributeValue{":s": str(schema), ":t": str(peer.Tenant().String()), ":a": str(peer.Account()),
			":i": str(p.alias.incarnation.String()), ":r": protectedUint(revision), ":yes": &types.AttributeValueMemberBOOL{Value: true}}
	}
	const exact = "#s=:s AND #t=:t AND #a=:a AND #i=:i AND #r=:r AND #on=:yes"
	aliasNames, aliasValues := names(), values(privatePeerAliasSchema, p.alias.revision)
	aliasNames["#ref"], aliasValues[":ref"] = "reference", str(p.alias.reference.String())
	return []types.TransactWriteItem{
		{ConditionCheck: &types.ConditionCheck{TableName: &table, Key: privatePeerAliasKey(peer.Tenant(), p.alias.reference),
			ConditionExpression: aws.String(exact + " AND #ref=:ref"), ExpressionAttributeNames: aliasNames, ExpressionAttributeValues: aliasValues}},
		p.account.condition(table),
	}
}

func (a privateCanonicalAccount) condition(table string) types.TransactWriteItem {
	peer := a.target
	return types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
		TableName: &table, Key: privatePeerAccountKey(peer),
		ConditionExpression:      aws.String("#s=:s AND #t=:t AND #a=:a AND #i=:i AND #r=:r AND #on=:yes"),
		ExpressionAttributeNames: map[string]string{"#s": "schema", "#t": "tenant", "#a": "account", "#i": "incarnation", "#r": "revision", "#on": "active"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":s": str(privatePeerAccountSchema), ":t": str(peer.Tenant().String()),
			":a": str(peer.Account()), ":i": str(a.incarnation.String()), ":r": protectedUint(a.revision), ":yes": &types.AttributeValueMemberBOOL{Value: true}},
	}}
}
