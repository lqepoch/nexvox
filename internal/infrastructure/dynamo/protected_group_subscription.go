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
	if g == nil || ctx == nil {
		return identity.ErrUnavailable
	}
	scope := route.Scope()
	if !protectedActorValid(actor) || !route.Valid() || !groupAdmissionKind(route.Kind()) || scope.Tenant() != actor.Tenant || scope.World() != actor.World {
		return identity.ErrUnauthenticated
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	until, _ := ctx.Deadline()
	if ctx.Err() != nil || !time.Now().Before(until) {
		return identity.ErrUnavailable
	}
	keys := [3]map[string]types.AttributeValue{
		protectedBindingKey(actor.Tenant, actor.Account), protectedGroupDefinitionKey(route), protectedGroupMemberKey(route, actor.Account),
	}
	items := make([]types.TransactGetItem, 0, len(keys))
	for _, key := range keys {
		items = append(items, types.TransactGetItem{Get: &types.Get{TableName: &g.table, Key: key}})
	}
	out, err := g.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: items}, singleAttempt)
	now := time.Now()
	if err != nil || out == nil || len(out.Responses) != len(keys) || ctx.Err() != nil || !now.Before(until) {
		return identity.ErrUnavailable
	}
	binding, err := readProtectedBinding(out.Responses[0].Item, keys[0])
	switch {
	case errors.Is(err, identity.ErrNoBinding):
		return identity.ErrUnauthenticated
	case err != nil:
		return identity.ErrUnavailable
	case !binding.Active || binding.Actor != actor || !now.Before(binding.ValidUntil):
		return identity.ErrUnauthenticated
	}
	definition, member := out.Responses[1].Item, out.Responses[2].Item
	if len(definition) == 0 || len(member) == 0 {
		return identity.ErrUnauthenticated
	}
	active, activeOK := groupFlag(definition, "active")
	revision := protectedReadUint(definition["revision"])
	if len(definition) != 9 || !protectedExactKey(definition, keys[1]) || getString(definition, "schema") != protectedGroupDefinitionSchema ||
		!exactGroupScope(definition, route) || revision == 0 || !activeOK {
		return identity.ErrUnavailable
	}
	present, presentOK := groupFlag(member, "present")
	subscribe, subscribeOK := groupFlag(member, "subscribe")
	defRevision := protectedReadUint(member["definition_revision"])
	if len(member) != 15 || !protectedExactKey(member, keys[2]) || getString(member, "schema") != protectedGroupMemberSchema ||
		!exactGroupScope(member, route) || getString(member, "account") != actor.Account.String() || getString(member, "character") != actor.Character.String() ||
		protectedReadUint(member["revision"]) == 0 || defRevision == 0 || !presentOK || !subscribeOK ||
		protectedReadUint(member["generation"]) == 0 || protectedReadUint(member["binding_revision"]) == 0 {
		return identity.ErrUnavailable
	}
	if !active || !present || !subscribe || defRevision != revision ||
		protectedReadUint(member["generation"]) != uint64(actor.Generation) || protectedReadUint(member["binding_revision"]) != actor.Revision {
		return identity.ErrUnauthenticated
	}
	if ctx.Err() != nil || !time.Now().Before(until) {
		return identity.ErrUnavailable
	}
	return nil
}
