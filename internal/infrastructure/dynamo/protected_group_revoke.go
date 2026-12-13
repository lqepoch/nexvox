package dynamo

import (
	"context"
	"errors"
	"math"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const protectedGroupWriterSchema = "nexvox-typed-group-removal-writer-v1"

type protectedGroupWriter interface {
	TransactWriteItems(context.Context, *dynamodb.TransactWriteItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error)
}

// GroupRemovalOwner owns a pre-provisioned writer epoch for privilege-reducing updates only.
// GroupRemovalOwner 持有预配置的写入代次，只能收回权限。
type GroupRemovalOwner struct {
	table  string
	client protectedGroupWriter
	route  channel.RoutingKey
	writer message.ID
	epoch  uint64
}

// NewGroupRemovalOwner pins one trusted operator-owned route; it does not create authorization rows.
// NewGroupRemovalOwner 固定一个可信运营方频道；不创建授权记录。
func NewGroupRemovalOwner(table string, client protectedGroupWriter, route channel.RoutingKey, writer message.ID, epoch uint64) (*GroupRemovalOwner, error) {
	if client == nil || !validSessionAuthorityTable(table) || !route.Valid() || (!groupAdmissionKind(route.Kind()) || route.Kind() == channel.KindEvent) || writer.String() == "" || epoch == 0 {
		return nil, identity.ErrInvalidConfig
	}
	return &GroupRemovalOwner{table: table, client: client, route: route, writer: writer, epoch: epoch}, nil
}

func protectedGroupWriterKey(route channel.RoutingKey, writer message.ID) map[string]types.AttributeValue {
	scope := route.Scope()
	kind := strconv.FormatUint(uint64(route.Kind()), 10)
	return map[string]types.AttributeValue{"pk": str("typed-group-remove-writer#" + hash(scope.Tenant().String(), scope.World().String(), kind, route.ID().String(), writer.String())), "sk": str("v1")}
}

// Revoke removes an exact member's presence and subscribe permission with one confirmed transaction.
// An unconfirmed result does not authorize automatic retry. This is not active socket removal.
// Revoke 通过一次确认事务收回确切成员的存在状态和订阅权限。
// 未确认结果不允许自动重试。本方法不主动断开现有连接。
func (g *GroupRemovalOwner) Revoke(ctx context.Context, member identity.ProtectedActor, definition, revision uint64) (uint64, error) {
	if g == nil || ctx == nil || !protectedActorValid(member) || member.Tenant != g.route.Scope().Tenant() ||
		member.World != g.route.Scope().World() || definition == 0 || revision == 0 || revision == math.MaxUint64 {
		return 0, identity.ErrInvalidConfig
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	deadline, _ := ctx.Deadline()
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return 0, identity.ErrUnavailable
	}
	yes, no := &types.AttributeValueMemberBOOL{Value: true}, &types.AttributeValueMemberBOOL{}
	writerFields, writerValues := groupRouteNames(), groupRouteValues(g.route, protectedGroupWriterSchema)
	writerFields["#owner"], writerFields["#epoch"], writerFields["#enabled"] = "owner", "epoch", "enabled"
	writerValues[":owner"], writerValues[":epoch"], writerValues[":yes"] = str(g.writer.String()), protectedUint(g.epoch), yes
	defFields, defValues := groupRouteNames(), groupRouteValues(g.route, protectedDefinitionSchema(g.route.Kind()))
	defFields["#revision"], defFields["#active"] = "revision", "active"
	defValues[":definition"], defValues[":yes"] = protectedUint(definition), yes
	memberFields, memberValues := groupRouteNames(), groupRouteValues(g.route, protectedGroupMemberSchema)
	memberFields["#account"], memberFields["#actor"] = "account", "character"
	memberFields["#gen"], memberFields["#binding"], memberFields["#definition"] = "generation", "binding_revision", "definition_revision"
	memberFields["#revision"], memberFields["#present"], memberFields["#subscribe"] = "revision", "present", "subscribe"
	memberValues[":account"], memberValues[":actor"] = str(member.Account.String()), str(member.Character.String())
	memberValues[":gen"], memberValues[":binding"], memberValues[":definition"] = protectedUint(uint64(member.Generation)), protectedUint(member.Revision), protectedUint(definition)
	memberValues[":old"], memberValues[":next"], memberValues[":yes"], memberValues[":no"] = protectedUint(revision), protectedUint(revision+1), yes, no
	out, err := g.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
		{ConditionCheck: &types.ConditionCheck{TableName: &g.table, Key: protectedGroupWriterKey(g.route, g.writer),
			ConditionExpression: aws.String(groupRouteExact + " AND #owner=:owner AND #epoch=:epoch AND #enabled=:yes"), ExpressionAttributeNames: writerFields, ExpressionAttributeValues: writerValues}},
		{ConditionCheck: &types.ConditionCheck{TableName: &g.table, Key: protectedGroupDefinitionKey(g.route),
			ConditionExpression: aws.String(groupRouteExact + " AND #active=:yes AND #revision=:definition"), ExpressionAttributeNames: defFields, ExpressionAttributeValues: defValues}},
		{Update: &types.Update{TableName: &g.table, Key: protectedGroupMemberKey(g.route, member.Account),
			ConditionExpression: aws.String(groupRouteExact + " AND #account=:account AND #actor=:actor AND #gen=:gen AND #binding=:binding AND #definition=:definition AND #revision=:old AND #present=:yes"),
			UpdateExpression:    aws.String("SET #revision=:next, #present=:no, #subscribe=:no"), ExpressionAttributeNames: memberFields, ExpressionAttributeValues: memberValues}},
	}}, singleAttempt)
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return 0, identity.ErrUnavailable
	}
	if err := groupMutationResult(out, err); err != nil {
		return 0, err
	}
	return revision + 1, nil
}

const groupRouteExact = "#s=:s AND #t=:t AND #w=:w AND #k=:k AND #c=:c"

func groupRouteNames() map[string]string {
	return map[string]string{"#s": "schema", "#t": "tenant", "#w": "world", "#k": "kind", "#c": "channel"}
}

func groupRouteValues(route channel.RoutingKey, schema string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{":s": str(schema), ":t": str(route.Scope().Tenant().String()),
		":w": str(route.Scope().World().String()), ":k": protectedUint(uint64(route.Kind())), ":c": str(route.ID().String())}
}

func groupMutationResult(out *dynamodb.TransactWriteItemsOutput, err error) error {
	var canceled *types.TransactionCanceledException
	if errors.As(err, &canceled) {
		for _, reason := range canceled.CancellationReasons {
			if aws.ToString(reason.Code) == "ConditionalCheckFailed" {
				return identity.ErrUnauthenticated
			}
		}
	}
	if out == nil || err != nil {
		return identity.ErrUnavailable
	}
	return nil
}
