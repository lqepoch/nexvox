package dynamo

import (
	"context"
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

const (
	groupPlacementWriterSchema = "nexvox-typed-group-placement-writer-v1"
	groupRosterSchema          = "nexvox-typed-group-game-roster-v1"
	groupRosterAppliedSchema   = "nexvox-typed-group-roster-applied-v1"
)

// GroupPlacementOwner applies an independently managed game roster entitlement, not a client claim.
// GroupPlacementOwner 应用独立管理的游戏名册授权，不使用客户端声明。
type GroupPlacementOwner struct {
	table  string
	client protectedGroupWriter
	route  channel.RoutingKey
	writer message.ID
	epoch  uint64
}

// NewGroupPlacementOwner requires an exact authorized owner separate from the removal writer.
// NewGroupPlacementOwner 要求一个与移除写入方分离的确切授权方。
func NewGroupPlacementOwner(table string, client protectedGroupWriter, route channel.RoutingKey, writer message.ID, epoch uint64) (*GroupPlacementOwner, error) {
	if client == nil || !validSessionAuthorityTable(table) || !route.Valid() || (!groupAdmissionKind(route.Kind()) || route.Kind() == channel.KindEvent) || writer.String() == "" || epoch == 0 {
		return nil, identity.ErrInvalidConfig
	}
	return &GroupPlacementOwner{table: table, client: client, route: route, writer: writer, epoch: epoch}, nil
}

func groupPlacementWriterKey(route channel.RoutingKey, writer message.ID) map[string]types.AttributeValue {
	scope := route.Scope()
	kind := strconv.FormatUint(uint64(route.Kind()), 10)
	return map[string]types.AttributeValue{"pk": str("typed-group-place-writer#" + hash(scope.Tenant().String(), scope.World().String(), kind, route.ID().String(), writer.String())), "sk": str("v1")}
}

func groupRosterKey(route channel.RoutingKey, account identity.UserID) map[string]types.AttributeValue {
	scope := route.Scope()
	kind := strconv.FormatUint(uint64(route.Kind()), 10)
	return map[string]types.AttributeValue{"pk": str("typed-group-game-member#" + hash(scope.Tenant().String(), scope.World().String(), kind, route.ID().String(), account.String())), "sk": str("v1")}
}

func groupRosterAppliedKey(route channel.RoutingKey, account identity.UserID) map[string]types.AttributeValue {
	scope := route.Scope()
	kind := strconv.FormatUint(uint64(route.Kind()), 10)
	return map[string]types.AttributeValue{"pk": str("typed-group-applied-member#" + hash(scope.Tenant().String(), scope.World().String(), kind, route.ID().String(), account.String())), "sk": str("v1")}
}

// Place conditionally sets one member from current independent roster evidence.
// It does not issue a player session or permit current delivery, and it never retries.
// Place 从当前独立名册证据有条件地设置一个成员。
// 不签发玩家会话、不允许实时投递，也不自动重试。
func (g *GroupPlacementOwner) Place(ctx context.Context, member identity.ProtectedActor, definition, rosterRevision, expected uint64) (uint64, error) {
	if g == nil || ctx == nil || !protectedActorValid(member) || member.Tenant != g.route.Scope().Tenant() ||
		member.World != g.route.Scope().World() || definition == 0 || rosterRevision == 0 || expected == math.MaxUint64 {
		return 0, identity.ErrInvalidConfig
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	deadline, _ := ctx.Deadline()
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return 0, identity.ErrUnavailable
	}
	yes := &types.AttributeValueMemberBOOL{Value: true}
	check := func(key map[string]types.AttributeValue, predicate string, names map[string]string, values map[string]types.AttributeValue) types.TransactWriteItem {
		return types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{TableName: &g.table, Key: key,
			ConditionExpression: aws.String(predicate), ExpressionAttributeNames: names, ExpressionAttributeValues: values}}
	}
	writerNames, writerValues := groupRouteNames(), groupRouteValues(g.route, groupPlacementWriterSchema)
	writerNames["#owner"], writerNames["#epoch"], writerNames["#enabled"] = "owner", "epoch", "enabled"
	writerValues[":owner"], writerValues[":epoch"], writerValues[":yes"] = str(g.writer.String()), protectedUint(g.epoch), yes
	definitionNames, definitionValues := groupRouteNames(), groupRouteValues(g.route, protectedDefinitionSchema(g.route.Kind()))
	definitionNames["#revision"], definitionNames["#active"] = "revision", "active"
	definitionValues[":definition"], definitionValues[":yes"] = protectedUint(definition), yes
	definitionPredicate := groupRouteExact + " AND #active=:yes AND #revision=:definition"
	rosterNames, rosterValues := groupRouteNames(), groupRouteValues(g.route, groupRosterSchema)
	rosterNames["#account"], rosterNames["#actor"], rosterNames["#gen"], rosterNames["#binding"] = "account", "character", "generation", "binding_revision"
	rosterNames["#definition"], rosterNames["#roster"], rosterNames["#allow"] = "definition_revision", "roster_revision", "allow"
	rosterValues[":account"], rosterValues[":actor"] = str(member.Account.String()), str(member.Character.String())
	rosterValues[":gen"], rosterValues[":binding"] = protectedUint(uint64(member.Generation)), protectedUint(member.Revision)
	rosterValues[":definition"], rosterValues[":roster"], rosterValues[":yes"] = protectedUint(definition), protectedUint(rosterRevision), yes
	actorItem := protectedActorItem(member)
	bindingNames := map[string]string{"#s": "schema", "#t": "tenant", "#w": "world", "#a": "account", "#c": "character", "#g": "generation", "#r": "binding_revision", "#b": "active"}
	bindingValues := map[string]types.AttributeValue{":s": str(bindingSchema), ":t": actorItem["tenant"], ":w": actorItem["world"],
		":a": actorItem["account"], ":c": actorItem["character"], ":g": actorItem["generation"], ":r": actorItem["binding_revision"], ":yes": yes}
	row := canonicalGroupMember(g.route, member, definition, expected+1, true, true)
	write := conditionalGroupMember(g.table, g.route, row, expected)

	// An accepted game entitlement can never be replayed to restore a removed member.
	// 已接收的游戏授权不能通过重放恢复已移除成员。
	applied := groupRosterAppliedKey(g.route, member.Account)
	for field, value := range row {
		switch field {
		case "tenant", "world", "kind", "channel", "account":
			applied[field] = value
		}
	}
	applied["schema"], applied["roster_revision"] = str(groupRosterAppliedSchema), protectedUint(rosterRevision)
	appliedNames, appliedValues := groupRouteNames(), groupRouteValues(g.route, groupRosterAppliedSchema)
	appliedNames["#account"], appliedNames["#roster"] = "account", "roster_revision"
	appliedValues[":account"], appliedValues[":roster"] = applied["account"], applied["roster_revision"]
	out, err := g.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
		check(groupPlacementWriterKey(g.route, g.writer), groupRouteExact+" AND #owner=:owner AND #epoch=:epoch AND #enabled=:yes", writerNames, writerValues),
		check(protectedGroupDefinitionKey(g.route), definitionPredicate, definitionNames, definitionValues),
		check(protectedBindingKey(member.Tenant, member.Account), "#s=:s AND #t=:t AND #w=:w AND #a=:a AND #c=:c AND #g=:g AND #r=:r AND #b=:yes", bindingNames, bindingValues),
		check(groupRosterKey(g.route, member.Account), groupRouteExact+" AND #account=:account AND #actor=:actor AND #gen=:gen AND #binding=:binding AND #definition=:definition AND #roster=:roster AND #allow=:yes", rosterNames, rosterValues),
		write,
		{Put: &types.Put{TableName: &g.table, Item: applied, ConditionExpression: aws.String("attribute_not_exists(pk) OR (" + groupRouteExact + " AND #account=:account AND #roster<:roster)"),
			ExpressionAttributeNames: appliedNames, ExpressionAttributeValues: appliedValues}},
	}}, singleAttempt)
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return 0, identity.ErrUnavailable
	}
	if err := groupMutationResult(out, err); err != nil {
		return 0, err
	}
	return expected + 1, nil
}

func canonicalGroupMember(route channel.RoutingKey, actor identity.ProtectedActor, definition, revision uint64, present, subscribe bool) map[string]types.AttributeValue {
	row := protectedGroupMemberKey(route, actor.Account)
	protectGroupActorRow(row, route, actor, protectedGroupMemberSchema)
	row["revision"], row["definition_revision"] = protectedUint(revision), protectedUint(definition)
	row["present"], row["subscribe"] = &types.AttributeValueMemberBOOL{Value: present}, &types.AttributeValueMemberBOOL{Value: subscribe}
	return row
}

func protectGroupActorRow(row map[string]types.AttributeValue, route channel.RoutingKey, actor identity.ProtectedActor, schema string) {
	row["schema"], row["tenant"], row["world"], row["channel"] = str(schema), str(actor.Tenant.String()), str(actor.World.String()), str(route.ID().String())
	row["kind"], row["account"], row["character"] = protectedUint(uint64(route.Kind())), str(actor.Account.String()), str(actor.Character.String())
	row["generation"], row["binding_revision"] = protectedUint(uint64(actor.Generation)), protectedUint(actor.Revision)
}

func conditionalGroupMember(table string, route channel.RoutingKey, row map[string]types.AttributeValue, expected uint64) types.TransactWriteItem {
	write := types.TransactWriteItem{Put: &types.Put{TableName: &table, Item: row, ConditionExpression: aws.String("attribute_not_exists(pk)")}}
	if expected != 0 {
		names, values := groupRouteNames(), groupRouteValues(route, protectedGroupMemberSchema)
		names["#a"], names["#d"], names["#r"] = "account", "definition_revision", "revision"
		values[":a"], values[":d"], values[":r"] = row["account"], row["definition_revision"], protectedUint(expected)
		write.Put.ConditionExpression = aws.String(groupRouteExact + " AND #a=:a AND #d<=:d AND #r=:r")
		write.Put.ExpressionAttributeNames, write.Put.ExpressionAttributeValues = names, values
	}
	return write
}
