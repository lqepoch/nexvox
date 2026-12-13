package dynamo

import (
	"context"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

const (
	privateSenderAnchorSchema    = "nexvox-private-sender-session-anchor-v2"
	privateSenderDirectorySchema = "nexvox-private-sender-directory-v2"
)

type privateSenderAnchor struct {
	digest           identity.SessionDigest
	actor            identity.ProtectedActor
	tag, incarnation message.ID
	revision         uint64
}

func privateSenderAnchorKey(digest identity.SessionDigest) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": str("private-sender-anchor#" + hash(string(digest[:]))), "sk": str("v2")}
}

func privateSenderDirectoryKey(tenant channel.TenantID, tag message.ID) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": str("private-sender-directory#" + hash(tenant.String(), tag.String())), "sk": str("v2")}
}

// A trusted versioned issuer owns this row. A legacy session without an anchor is not a DM credential.
// 此记录由可信的版本化签发方管理；没有锚点的旧版会话不是私信凭证。
func readPrivateSenderAnchor(digest identity.SessionDigest, actor identity.ProtectedActor, row map[string]types.AttributeValue) (privateSenderAnchor, error) {
	tag, te := message.ParseID(getString(row, "directory_tag"))
	incarnation, ie := message.ParseID(getString(row, "incarnation"))
	revision := protectedReadUint(row["revision"])
	if te != nil || ie != nil || revision == 0 || len(row) != 10 ||
		!protectedExactKey(row, privateSenderAnchorKey(digest)) || getString(row, "schema") != privateSenderAnchorSchema ||
		getString(row, "tenant") != actor.Tenant.String() || getString(row, "account") != actor.Account.String() ||
		protectedReadUint(row["generation"]) != uint64(actor.Generation) || protectedReadUint(row["binding_revision"]) != actor.Revision {
		return privateSenderAnchor{}, privatemessage.ErrDenied
	}
	return privateSenderAnchor{digest: digest, actor: actor, tag: tag, incarnation: incarnation, revision: revision}, nil
}

func (a privateSenderAnchor) currentDirectory(row map[string]types.AttributeValue) bool {
	return len(row) == 9 && protectedExactKey(row, privateSenderDirectoryKey(a.actor.Tenant, a.tag)) &&
		getString(row, "schema") == privateSenderDirectorySchema && getString(row, "tenant") == a.actor.Tenant.String() &&
		getString(row, "account") == a.actor.Account.String() && getString(row, "directory_tag") == a.tag.String() &&
		getString(row, "incarnation") == a.incarnation.String() && protectedReadUint(row["revision"]) == a.revision && privatePeerActive(row)
}

func (a privateSenderAnchor) conditions(table string, account privateCanonicalAccount) []types.TransactWriteItem {
	names := func() map[string]string {
		return map[string]string{"#s": "schema", "#t": "tenant", "#a": "account", "#i": "incarnation", "#r": "revision", "#tag": "directory_tag"}
	}
	values := func(schema string) map[string]types.AttributeValue {
		return map[string]types.AttributeValue{":s": str(schema), ":t": str(a.actor.Tenant.String()), ":a": str(a.actor.Account.String()),
			":i": str(a.incarnation.String()), ":r": protectedUint(a.revision), ":tag": str(a.tag.String())}
	}
	const exact = "#s=:s AND #t=:t AND #a=:a AND #i=:i AND #r=:r AND #tag=:tag"
	anchorNames, anchorValues := names(), values(privateSenderAnchorSchema)
	anchorNames["#g"], anchorNames["#br"] = "generation", "binding_revision"
	anchorValues[":g"], anchorValues[":br"] = protectedUint(uint64(a.actor.Generation)), protectedUint(a.actor.Revision)
	directoryNames, directoryValues := names(), values(privateSenderDirectorySchema)
	directoryNames["#on"], directoryValues[":yes"] = "active", &types.AttributeValueMemberBOOL{Value: true}
	return []types.TransactWriteItem{
		{ConditionCheck: &types.ConditionCheck{TableName: &table, Key: privateSenderAnchorKey(a.digest),
			ConditionExpression: aws.String(exact + " AND #g=:g AND #br=:br"), ExpressionAttributeNames: anchorNames, ExpressionAttributeValues: anchorValues}},
		{ConditionCheck: &types.ConditionCheck{TableName: &table, Key: privateSenderDirectoryKey(a.actor.Tenant, a.tag),
			ConditionExpression: aws.String(exact + " AND #on=:yes"), ExpressionAttributeNames: directoryNames, ExpressionAttributeValues: directoryValues}},
		account.condition(table),
	}
}

// IssuePrivateAnchor creates the opaque session and verified directory anchor in the same transaction.
// IssuePrivateAnchor 在同一事务中创建不透明会话和已验证目录锚点。
func (s *SessionAuthority) IssuePrivateAnchor(ctx context.Context, digest identity.SessionDigest, row identity.IssuedSession, expected identity.SessionBinding, binding identity.VerifiedDirectoryBinding) error {
	version, ok := binding.StorageSnapshot(row.Actor)
	participant, err := channel.NewPrivateParticipant(row.Actor.Tenant, row.Actor.Account.String())
	if s == nil || !ok || err != nil || digest == (identity.SessionDigest{}) {
		return identity.ErrNoBinding
	}
	anchor := privateSenderAnchor{digest: digest, actor: row.Actor, tag: version.Tag, incarnation: version.Incarnation, revision: version.Revision}
	canonical := privateCanonicalAccount{target: participant, incarnation: version.Incarnation, revision: version.AccountRevision}
	item := privateSenderAnchorKey(digest)
	item["schema"], item["tenant"], item["account"] = str(privateSenderAnchorSchema), str(row.Actor.Tenant.String()), str(row.Actor.Account.String())
	item["directory_tag"], item["incarnation"], item["revision"] = str(version.Tag.String()), str(version.Incarnation.String()), protectedUint(version.Revision)
	item["generation"], item["binding_revision"] = protectedUint(uint64(row.Actor.Generation)), protectedUint(row.Actor.Revision)
	// The first condition in conditions checks an existing anchor for send; issuance instead creates it.
	// 发送路径的第一项条件核验现有锚点；签发路径改为创建它。
	writes := append(anchor.conditions(s.authorityTable, canonical)[1:], privateSendCreate(s.authorityTable, item))
	return s.issue(ctx, digest, row, expected, writes, singleAttempt)
}
