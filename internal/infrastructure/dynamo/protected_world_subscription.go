package dynamo

import (
	"context"
	"errors"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const protectedWorldSubscriptionSchema = "nexvox-protected-world-subscribe-v1"

type worldSubscriptionReader interface {
	TransactGetItems(context.Context, *dynamodb.TransactGetItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error)
}

// ProtectedWorldSubscription reads an operator-owned public World grant and its current actor binding.
// ProtectedWorldSubscription 读取运营方持有的公开世界订阅授权和当前主体绑定。
type ProtectedWorldSubscription struct {
	table  string
	client worldSubscriptionReader
}

// NewProtectedWorldSubscription takes a dedicated session authority table with explicitly provisioned grants.
// NewProtectedWorldSubscription 使用已显式配置订阅授权的专用会话权威表。
func NewProtectedWorldSubscription(table string, client worldSubscriptionReader) (*ProtectedWorldSubscription, error) {
	if !validSessionAuthorityTable(table) || client == nil {
		return nil, identity.ErrInvalidConfig
	}
	return &ProtectedWorldSubscription{table: table, client: client}, nil
}

// Authorize admits a new subscription only. It does not grant send, delivery, history, or recovery.
// Authorize 仅允许新订阅，不授予发送、投递、历史或恢复权限。
func (g *ProtectedWorldSubscription) Authorize(ctx context.Context, actor identity.ProtectedActor, route channel.WorldChannelKey) error {
	if g == nil || ctx == nil {
		return identity.ErrUnavailable
	}
	if !protectedActorValid(actor) || !route.Valid() || route.Tenant() != actor.Tenant || route.World() != actor.World {
		return identity.ErrUnauthenticated
	}
	ctx, cancel := context.WithTimeout(ctx, requestBudget)
	defer cancel()
	deadline, _ := ctx.Deadline()
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return identity.ErrUnavailable
	}
	bindingKey := protectedBindingKey(actor.Tenant, actor.Account)
	routeKey := protectedWorldSubscriptionKey(route)
	result, err := g.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
		{Get: &types.Get{TableName: &g.table, Key: bindingKey}},
		{Get: &types.Get{TableName: &g.table, Key: routeKey}},
	}}, singleAttempt)
	now := time.Now()
	if err != nil || result == nil || len(result.Responses) != 2 || ctx.Err() != nil || !now.Before(deadline) {
		return identity.ErrUnavailable
	}
	binding, err := readProtectedBinding(result.Responses[0].Item, bindingKey)
	switch {
	case errors.Is(err, identity.ErrNoBinding):
		return identity.ErrUnauthenticated
	case err != nil:
		return identity.ErrUnavailable
	case binding.Actor != actor || !binding.Active || !now.Before(binding.ValidUntil):
		return identity.ErrUnauthenticated
	}
	row := result.Responses[1].Item
	if len(row) == 0 {
		return identity.ErrUnauthenticated
	}
	allow, ok := row["public_live"].(*types.AttributeValueMemberBOOL)
	if len(row) != 8 || !protectedExactKey(row, routeKey) ||
		protectedText(row["schema"]) != protectedWorldSubscriptionSchema ||
		protectedText(row["tenant"]) != route.Tenant().String() ||
		protectedText(row["world"]) != route.World().String() ||
		protectedText(row["channel"]) != route.Channel().String() ||
		protectedReadUint(row["revision"]) == 0 || !ok || allow == nil {
		return identity.ErrUnavailable
	}
	if !allow.Value {
		return identity.ErrUnauthenticated
	}
	return nil
}

func protectedWorldSubscriptionKey(route channel.WorldChannelKey) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": protectedS("world-live#" + hash(route.Tenant().String(), route.World().String(), route.Channel().String())),
		"sk": protectedS("v1"),
	}
}
