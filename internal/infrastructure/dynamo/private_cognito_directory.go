package dynamo

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// PrivateCognitoDirectory resolves the versioned subject link and its untimed canonical account together.
// PrivateCognitoDirectory 一致地解析版本化的主体关联及其无到期时间的规范账户。
type PrivateCognitoDirectory struct {
	authority *SessionAuthority
	issuer    string
	tenant    channel.TenantID
}

// NewPrivateCognitoDirectory selects the scope of the independent V2 directory authority.
// NewPrivateCognitoDirectory 选定独立 V2 目录权威的作用域。
func NewPrivateCognitoDirectory(authority *SessionAuthority, issuer string, tenant channel.TenantID) (*PrivateCognitoDirectory, error) {
	if authority == nil || authority.client == nil || tenant.String() == "" || !bindingComponent(issuer, 512) {
		return nil, identity.ErrInvalidConfig
	}
	return &PrivateCognitoDirectory{authority: authority, issuer: issuer, tenant: tenant}, nil
}

func privateCognitoTag(external identity.IssuerSubject) (message.ID, error) {
	return message.ParseID("directory-" + hash(external.Issuer, external.Subject))
}

// ResolveBinding never treats a legacy or unknown directory row as a private sender.
// ResolveBinding 从不将旧版或未知目录记录视为私信发送方。
func (r *PrivateCognitoDirectory) ResolveBinding(ctx context.Context, external identity.IssuerSubject) (identity.Binding, error) {
	if r == nil || ctx == nil || external.Issuer != r.issuer || !bindingComponent(external.Subject, 256) {
		return identity.Binding{}, identity.ErrNoBinding
	}
	tag, err := privateCognitoTag(external)
	if err != nil {
		return identity.Binding{}, identity.ErrNoBinding
	}
	read, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	start := time.Now()
	table := r.authority.authorityTable
	key := privateSenderDirectoryKey(r.tenant, tag)
	out, err := r.authority.client.GetItem(read, &dynamodb.GetItemInput{TableName: &table, Key: key, ConsistentRead: aws.Bool(true)}, singleAttempt)
	if err != nil || out == nil || read.Err() != nil {
		return identity.Binding{}, identity.ErrUnavailable
	}
	user, ue := identity.ParseUserID(getString(out.Item, "account"))
	incarnation, ie := message.ParseID(getString(out.Item, "incarnation"))
	participant, pe := channel.NewPrivateParticipant(r.tenant, user.String())
	discovery := privateSenderAnchor{actor: identity.ProtectedActor{Tenant: r.tenant, Account: user}, tag: tag, incarnation: incarnation, revision: protectedReadUint(out.Item["revision"])}
	if ue != nil || ie != nil || pe != nil || discovery.revision == 0 || !discovery.currentDirectory(out.Item) {
		return identity.Binding{}, identity.ErrNoBinding
	}
	check, err := r.authority.client.TransactGetItems(read, &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
		{Get: &types.Get{TableName: &table, Key: key}},
		{Get: &types.Get{TableName: &table, Key: privatePeerAccountKey(participant)}},
	}}, singleAttempt)
	if err != nil || check == nil || len(check.Responses) != 2 || !bindingLookupTimely(read, time.Now()) {
		return identity.Binding{}, identity.ErrUnavailable
	}
	account, err := readPrivateCanonicalAccount(participant, incarnation, check.Responses[1].Item)
	if err != nil || !discovery.currentDirectory(check.Responses[0].Item) {
		return identity.Binding{}, identity.ErrNoBinding
	}
	// This observation has a local issue budget, not an expiry predicate on the untimed account.
	// 此观察具有本地签发时限，不是对无到期账户状态的过期判定。
	return identity.Binding{External: external, Tenant: r.tenant, User: user, ObservedAt: start, ValidUntil: start.Add(time.Minute),
		DirectoryVersion: identity.DirectoryVersion{Tag: tag, Incarnation: incarnation, Revision: discovery.revision, AccountRevision: account.revision}}, nil
}
