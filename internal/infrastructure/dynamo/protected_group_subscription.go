package dynamo

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const (
	protectedGroupDefinitionSchema = "nexvox-typed-group-definition-v1"
	protectedGroupMemberSchema     = "nexvox-typed-group-member-v1"
	protectedGroupSendSchema       = "nexvox-typed-group-send-v1"
)

type protectedGroupReader interface {
	TransactGetItems(context.Context, *dynamodb.TransactGetItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error)
}

// ProtectedGroupSubscription reads one coherent actor, definition, membership and explicit subscribe scope.
// ProtectedGroupSubscription 一致读取主体、频道定义、成员关系及显式订阅权限。
type ProtectedGroupSubscription struct {
	table  string
	client protectedGroupReader
}

// NewProtectedGroupSubscription accepts a specifically provisioned authority, never a default.
// NewProtectedGroupSubscription 接受显式配置的权威方，不使用默认权威。
func NewProtectedGroupSubscription(table string, client protectedGroupReader) (*ProtectedGroupSubscription, error) {
	if client == nil || !validSessionAuthorityTable(table) {
		return nil, identity.ErrInvalidConfig
	}
	return &ProtectedGroupSubscription{table: table, client: client}, nil
}

func groupAdmissionKind(kind channel.ChannelKind) bool {
	switch kind {
	case channel.KindGuild, channel.KindAlliance, channel.KindParty, channel.KindRaid:
		return true
	default:
		return false
	}
}

func protectedGroupDefinitionKey(route channel.RoutingKey) map[string]types.AttributeValue {
	scope := route.Scope()
	kind := strconv.FormatUint(uint64(route.Kind()), 10)
	return map[string]types.AttributeValue{"pk": str("typed-group#" + hash(scope.Tenant().String(), scope.World().String(), kind, route.ID().String())), "sk": str("DEFINITION#v1")}
}

func protectedGroupMemberKey(route channel.RoutingKey, account identity.UserID) map[string]types.AttributeValue {
	scope := route.Scope()
	kind := strconv.FormatUint(uint64(route.Kind()), 10)
	return map[string]types.AttributeValue{"pk": str("typed-group-member#" + hash(scope.Tenant().String(), scope.World().String(), kind, route.ID().String(), account.String())), "sk": str("MEMBER#v1")}
}

func protectedGroupSendKey(route channel.RoutingKey, account identity.UserID) map[string]types.AttributeValue {
	scope := route.Scope()
	kind := strconv.FormatUint(uint64(route.Kind()), 10)
	return map[string]types.AttributeValue{"pk": str("typed-group-send#" + hash(scope.Tenant().String(), scope.World().String(), kind, route.ID().String(), account.String())), "sk": str("SEND#v1")}
}

func exactGroupScope(row map[string]types.AttributeValue, route channel.RoutingKey) bool {
	return getString(row, "tenant") == route.Scope().Tenant().String() && getString(row, "world") == route.Scope().World().String() &&
		getString(row, "channel") == route.ID().String() && protectedReadUint(row["kind"]) == uint64(route.Kind())
}

func groupFlag(row map[string]types.AttributeValue, name string) (bool, bool) {
	value, ok := row[name].(*types.AttributeValueMemberBOOL)
	return ok && value != nil && value.Value, ok && value != nil
}

// Authorize permits only fresh group subscription; it gives no delivery or publication permission.
// Authorize 只允许新的群组订阅，不提供投递或发布权限。
func (g *ProtectedGroupSubscription) Authorize(ctx context.Context, actor identity.ProtectedActor, route channel.RoutingKey) error {
	_, err := g.Observe(ctx, actor, route)
	return err
}

// Observe returns the version of one coherent positive membership, never a wire grant.
// Observe 返回一次一致且有效的成员版本，不颁发线上授权凭证。
func (g *ProtectedGroupSubscription) Observe(ctx context.Context, actor identity.ProtectedActor, route channel.RoutingKey) (channel.GroupMembershipVersion, error) {
	return g.observe(ctx, actor, route, false)
}

// AuthorizeSend inspects independent send authority together with the exact current group membership.
// AuthorizeSend 将独立发送权威与当前确切群组成员关系一起核验。
func (g *ProtectedGroupSubscription) AuthorizeSend(ctx context.Context, actor identity.ProtectedActor, route channel.RoutingKey) error {
	_, err := g.observe(ctx, actor, route, true)
	return err
}

func (g *ProtectedGroupSubscription) observe(ctx context.Context, actor identity.ProtectedActor, route channel.RoutingKey, send bool) (channel.GroupMembershipVersion, error) {
	var zero channel.GroupMembershipVersion
	if g == nil || ctx == nil {
		return zero, identity.ErrUnavailable
	}
	scope := route.Scope()
	if !protectedActorValid(actor) || !route.Valid() || !groupAdmissionKind(route.Kind()) || scope.Tenant() != actor.Tenant || scope.World() != actor.World {
		return zero, identity.ErrUnauthenticated
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	until, _ := ctx.Deadline()
	if ctx.Err() != nil || !time.Now().Before(until) {
		return zero, identity.ErrUnavailable
	}
	keys := []map[string]types.AttributeValue{
		protectedBindingKey(actor.Tenant, actor.Account), protectedGroupDefinitionKey(route), protectedGroupMemberKey(route, actor.Account),
	}
	if send {
		keys = append(keys, protectedGroupSendKey(route, actor.Account))
	}
	items := make([]types.TransactGetItem, 0, len(keys))
	for _, key := range keys {
		items = append(items, types.TransactGetItem{Get: &types.Get{TableName: &g.table, Key: key}})
	}
	out, err := g.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: items}, singleAttempt)
	now := time.Now()
	if err != nil || out == nil || len(out.Responses) != len(keys) || ctx.Err() != nil || !now.Before(until) {
		return zero, identity.ErrUnavailable
	}
	binding, err := readProtectedBinding(out.Responses[0].Item, keys[0])
	switch {
	case errors.Is(err, identity.ErrNoBinding):
		return zero, identity.ErrUnauthenticated
	case err != nil:
		return zero, identity.ErrUnavailable
	case !binding.Active || binding.Actor != actor || !now.Before(binding.ValidUntil):
		return zero, identity.ErrUnauthenticated
	}
	definition, member := out.Responses[1].Item, out.Responses[2].Item
	if len(definition) == 0 || len(member) == 0 {
		return zero, identity.ErrUnauthenticated
	}
	active, activeOK := groupFlag(definition, "active")
	revision := protectedReadUint(definition["revision"])
	if len(definition) != 9 || !protectedExactKey(definition, keys[1]) || getString(definition, "schema") != protectedGroupDefinitionSchema ||
		!exactGroupScope(definition, route) || revision == 0 || !activeOK {
		return zero, identity.ErrUnavailable
	}
	present, presentOK := groupFlag(member, "present")
	subscribe, subscribeOK := groupFlag(member, "subscribe")
	defRevision := protectedReadUint(member["definition_revision"])
	memberRevision := protectedReadUint(member["revision"])
	if len(member) != 15 || !protectedExactKey(member, keys[2]) || getString(member, "schema") != protectedGroupMemberSchema ||
		!exactGroupScope(member, route) || getString(member, "account") != actor.Account.String() || getString(member, "character") != actor.Character.String() ||
		memberRevision == 0 || defRevision == 0 || !presentOK || !subscribeOK ||
		protectedReadUint(member["generation"]) == 0 || protectedReadUint(member["binding_revision"]) == 0 {
		return zero, identity.ErrUnavailable
	}
	if !active || !present || !send && !subscribe || defRevision != revision ||
		protectedReadUint(member["generation"]) != uint64(actor.Generation) || protectedReadUint(member["binding_revision"]) != actor.Revision {
		return zero, identity.ErrUnauthenticated
	}
	if send {
		grant := out.Responses[3].Item
		allowed, typed := groupFlag(grant, "allowed")
		if len(grant) == 0 {
			return zero, identity.ErrUnauthenticated
		}
		if len(grant) != 15 || !protectedExactKey(grant, keys[3]) || getString(grant, "schema") != protectedGroupSendSchema ||
			!exactGroupScope(grant, route) || !typed || protectedReadUint(grant["revision"]) == 0 ||
			protectedReadUint(grant["definition_revision"]) == 0 || protectedReadUint(grant["member_revision"]) == 0 ||
			protectedReadUint(grant["generation"]) == 0 || protectedReadUint(grant["binding_revision"]) == 0 {
			return zero, identity.ErrUnavailable
		}
		if !allowed || getString(grant, "account") != actor.Account.String() || getString(grant, "character") != actor.Character.String() ||
			protectedReadUint(grant["definition_revision"]) != revision || protectedReadUint(grant["member_revision"]) != memberRevision ||
			protectedReadUint(grant["generation"]) != uint64(actor.Generation) || protectedReadUint(grant["binding_revision"]) != actor.Revision {
			return zero, identity.ErrUnauthenticated
		}
	}
	if ctx.Err() != nil || !time.Now().Before(until) {
		return zero, identity.ErrUnavailable
	}
	return channel.GroupMembershipVersion{Definition: revision, Member: memberRevision}, nil
}
