package dynamo

import (
	"context"
	"math"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/sessionrevocation"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/domain/session"
)

// ProtectedGeneration is a privileged writer for one independently approved protected binding.
// ProtectedGeneration 是一个仅针对经独立批准的受保护身份绑定的特权写入器。
// It does not provision, reactivate, or remap the binding or alter its expiry.
// 它不会配置、重新激活或重新映射绑定，也不会修改绑定的到期时间。
// The v1 binding has no separate incarnation: its owner must never recreate it or reuse revisions.
// v1 绑定没有单独的实例标识：其所有者不得重建绑定或复用修订号。
type ProtectedGeneration struct {
	authority *SessionAuthority
	tenant    channel.TenantID
	account   identity.UserID
	world     channel.WorldID
	character message.ID
}

var _ sessionrevocation.Authority = (*ProtectedGeneration)(nil)

// NewProtectedGeneration scopes the privileged writer to the exact approved account, character and world.
// NewProtectedGeneration 将特权写入器限定在确切批准的账户、角色和世界。
func NewProtectedGeneration(table string, client SessionAuthorityClient, target identity.ProtectedActor) (*ProtectedGeneration, error) {
	authority, err := NewSessionAuthority(table, client)
	if err != nil || !protectedActorValid(target) {
		return nil, identity.ErrInvalidConfig
	}
	return &ProtectedGeneration{authority: authority, tenant: target.Tenant, account: target.Account, world: target.World, character: target.Character}, nil
}

// CurrentGeneration reads the same active protected binding used by native session admission.
// CurrentGeneration 读取与原生会话准入使用的同一有效绑定。
func (w *ProtectedGeneration) CurrentGeneration(ctx context.Context, principal sessionregistry.Principal) (session.Generation, error) {
	binding, err := w.current(ctx, principal)
	return binding.Actor.Generation, err
}

func (w *ProtectedGeneration) current(ctx context.Context, principal sessionregistry.Principal) (identity.SessionBinding, error) {
	if w == nil || w.authority == nil || principal.Tenant() != w.tenant || principal.User() != w.account.String() {
		return identity.SessionBinding{}, sessionrevocation.ErrInvalid
	}
	if !sessionAuthorityContext(ctx) {
		return identity.SessionBinding{}, sessionrevocation.ErrUnconfirmed
	}
	binding, err := w.authority.CurrentBinding(ctx, w.tenant, w.account)
	if err != nil || !binding.Active || binding.Actor.Tenant != w.tenant || binding.Actor.Account != w.account ||
		binding.Actor.World != w.world || binding.Actor.Character != w.character || ctx.Err() != nil {
		return identity.SessionBinding{}, sessionrevocation.ErrUnconfirmed
	}
	return binding, nil
}

// CompareAndAdvance advances the exact generation and binding revision or returns an unconfirmed result.
// CompareAndAdvance 推进确切会话代次和绑定修订号，否则返回未确认结果。
func (w *ProtectedGeneration) CompareAndAdvance(ctx context.Context, principal sessionregistry.Principal, expected session.Generation) (session.Generation, error) {
	if expected == 0 {
		return 0, sessionrevocation.ErrInvalid
	}
	binding, err := w.current(ctx, principal)
	if err != nil {
		return 0, err
	}
	a := binding.Actor
	if a.Generation != expected {
		return 0, sessionrevocation.ErrUnconfirmed
	}
	if expected == math.MaxUint64 || a.Revision == math.MaxUint64 {
		return 0, sessionrevocation.ErrExhausted
	}
	names := map[string]string{"#s": "schema", "#t": "tenant", "#a": "account", "#c": "character", "#w": "world", "#g": "generation", "#r": "binding_revision", "#v": "valid_ns", "#b": "active"}
	values := map[string]types.AttributeValue{
		":s": protectedS(bindingSchema), ":t": protectedS(a.Tenant.String()), ":a": protectedS(a.Account.String()),
		":c": protectedS(a.Character.String()), ":w": protectedS(a.World.String()),
		":g": protectedUint(uint64(a.Generation)), ":r": protectedUint(a.Revision), ":v": protectedInt(binding.ValidUntil.UnixNano()),
		":b": &types.AttributeValueMemberBOOL{Value: true}, ":ng": protectedUint(uint64(expected + 1)), ":nr": protectedUint(a.Revision + 1),
	}
	if ctx.Err() != nil {
		return 0, sessionrevocation.ErrUnconfirmed
	}
	out, err := w.authority.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
		{Update: &types.Update{
			TableName: aws.String(w.authority.authorityTable), Key: protectedBindingKey(a.Tenant, a.Account),
			ConditionExpression:      aws.String("#s = :s AND #t = :t AND #a = :a AND #c = :c AND #w = :w AND #g = :g AND #r = :r AND #v = :v AND #b = :b"),
			UpdateExpression:         aws.String("SET #g = :ng, #r = :nr"),
			ExpressionAttributeNames: names, ExpressionAttributeValues: values,
		}},
	}}, func(o *dynamodb.Options) { o.Retryer = aws.NopRetryer{}; o.RetryMaxAttempts = 1 })
	if err != nil || out == nil {
		return 0, sessionrevocation.ErrUnconfirmed
	}
	return expected + 1, nil
}

// NewLocalProtectedRevocationOwner uses a tenant read scope and the exact approved write target on one table and client.
// NewLocalProtectedRevocationOwner 在同一数据表及客户端上使用租户读取范围和确切获准写入目标。
func NewLocalProtectedRevocationOwner(table string, client SessionAuthorityClient, target identity.ProtectedActor, cfg sessionrevocation.Config) (*sessionrevocation.Owner, error) {
	writer, err := NewProtectedGeneration(table, client, target)
	if err != nil {
		return nil, err
	}
	reader := protectedTenantGenerationReader{authority: writer.authority, tenant: target.Tenant}
	return sessionrevocation.NewWithGenerationReader(writer, reader, cfg)
}

// NewReadOnlyLocalRegistry builds the serving registry without a generation mutation capability.
// NewReadOnlyLocalRegistry 构建不具备会话代次修改权限的服务注册表。
func (s *SessionAuthority) NewReadOnlyLocalRegistry(tenant channel.TenantID, cfg sessionregistry.Config) (*sessionregistry.Registry, error) {
	if s == nil || tenant.String() == "" {
		return nil, identity.ErrInvalidConfig
	}
	return sessionregistry.New(protectedTenantGenerationReader{authority: s, tenant: tenant}, cfg)
}

type protectedTenantGenerationReader struct {
	authority *SessionAuthority
	tenant    channel.TenantID
}

func (r protectedTenantGenerationReader) CurrentGeneration(ctx context.Context, p sessionregistry.Principal) (session.Generation, error) {
	account, err := identity.ParseUserID(p.User())
	if err != nil || p.Tenant() != r.tenant {
		return 0, sessionrevocation.ErrInvalid
	}
	binding, err := r.authority.CurrentBinding(ctx, r.tenant, account)
	if err != nil || !binding.Active || binding.Actor.Tenant != r.tenant || binding.Actor.Account != account {
		return 0, sessionrevocation.ErrUnconfirmed
	}
	return binding.Actor.Generation, nil
}
