package dynamo

import (
	"context"
	"errors"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const protectedWorldSubscriptionSchema = "nexvox-protected-world-subscribe-v1"

type worldSubscriptionReader interface {
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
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
	grant, err := readProtectedWorldAudience(result.Responses[1].Item, route, routeKey)
	if err != nil {
		return err
	}
	if !grant.Enabled {
		return identity.ErrUnauthenticated
	}
	return nil
}

// WorldAudienceObservation is one strong observation, not permission to publish.
// WorldAudienceObservation 表示一次强一致观察，不授予发布权限。
type WorldAudienceObservation struct {
	Revision uint64
	Enabled  bool
	// Started bounds the age from before provider I/O, not from response receipt.
	// Started 从提供方 I/O 开始前约束观察时效，而不是从收到响应开始。
	Started time.Time
}

// Observe returns the exact public World audience grant for a route-owned refresh.
// Observe 返回确切的公开世界频道观众授权，供路由所有者刷新。
// Callers must not use this provider read in a per-recipient write hook.
// 调用方不得在逐接收者的写出回调里执行此提供方读取。
func (g *ProtectedWorldSubscription) Observe(ctx context.Context, route channel.WorldChannelKey) (WorldAudienceObservation, error) {
	if g == nil || !route.Valid() || ctx == nil {
		return WorldAudienceObservation{}, identity.ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, requestBudget)
	defer cancel()
	started := time.Now()
	deadline, _ := ctx.Deadline()
	if ctx.Err() != nil || !started.Before(deadline) {
		return WorldAudienceObservation{}, identity.ErrUnavailable
	}
	key := protectedWorldSubscriptionKey(route)
	row, err := g.client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &g.table, Key: key, ConsistentRead: aws.Bool(true)}, singleAttempt)
	if err != nil || row == nil || ctx.Err() != nil || !time.Now().Before(deadline) {
		return WorldAudienceObservation{}, identity.ErrUnavailable
	}
	observation, err := readProtectedWorldAudience(row.Item, route, key)
	if err != nil {
		return WorldAudienceObservation{}, err
	}
	observation.Started = started
	return observation, nil
}

func readProtectedWorldAudience(row map[string]types.AttributeValue, route channel.WorldChannelKey, key map[string]types.AttributeValue) (WorldAudienceObservation, error) {
	if len(row) == 0 {
		return WorldAudienceObservation{}, identity.ErrUnauthenticated
	}
	allow, ok := row["public_live"].(*types.AttributeValueMemberBOOL)
	revision := protectedReadUint(row["revision"])
	if len(row) != 8 || !protectedExactKey(row, key) ||
		protectedText(row["schema"]) != protectedWorldSubscriptionSchema ||
		protectedText(row["tenant"]) != route.Tenant().String() ||
		protectedText(row["world"]) != route.World().String() ||
		protectedText(row["channel"]) != route.Channel().String() ||
		revision == 0 || !ok || allow == nil {
		return WorldAudienceObservation{}, identity.ErrUnavailable
	}
	return WorldAudienceObservation{Revision: revision, Enabled: allow.Value}, nil
}

func protectedWorldSubscriptionKey(route channel.WorldChannelKey) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": protectedS("world-live#" + hash(route.Tenant().String(), route.World().String(), route.Channel().String())),
		"sk": protectedS("v1"),
	}
}
