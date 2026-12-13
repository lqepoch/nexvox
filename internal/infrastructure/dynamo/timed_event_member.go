package dynamo

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const (
	timedEventRosterSchema = "nexvox-timed-event-roster-applied-v1"
	timedEventViewerSchema = "nexvox-timed-event-viewer-v1"
)

// TimedEventRosterChange records an authoritative game-service decision, never a player join request.
// TimedEventRosterChange 记录游戏服务的权威决定，不接受玩家自行加入。
type TimedEventRosterChange struct {
	Account            identity.UserID
	DefinitionRevision uint64
	ExpectedMembership uint64
	GameRosterRevision uint64
	Present            bool
	Subscribe          bool
	Send               bool
}

// ApplyRoster projects the current game entitlement, membership and independent send right in one transaction.
// ApplyRoster 在同一事务内应用当前游戏授权、成员关系和独立发送权限。
func (o *TimedEventControl) ApplyRoster(ctx context.Context, proof identity.WorkloadEvidence, route channel.RoutingKey, in TimedEventRosterChange) (uint64, error) {
	call, stop, err := o.admit(ctx, proof)
	if err != nil {
		return 0, err
	}
	defer stop()
	if route.Kind() != channel.KindEvent || route.Scope() != o.scope {
		return 0, identity.ErrUnauthenticated
	}
	if in.Account.String() == "" || in.DefinitionRevision == 0 || in.ExpectedMembership == math.MaxUint64 ||
		in.GameRosterRevision == 0 || !in.Present && (in.Subscribe || in.Send) || in.Present && !(in.Subscribe || in.Send) {
		return 0, identity.ErrInvalidConfig
	}
	basis, err := o.rosterBasis(call, route, in.Account)
	if err != nil {
		return 0, err
	}
	_, endsAt, _ := basis.definition.EventWindow()
	until, _ := call.Deadline()
	if basis.definition.Lifecycle() != channel.ChannelActive || !endsAt.After(until) ||
		basis.definition.Revision() != in.DefinitionRevision || !basis.actor.ValidUntil.After(until) {
		return 0, identity.ErrUnauthenticated
	}
	revision := in.ExpectedMembership + 1
	receipt := timedRosterReceipt(route, basis.actor.Actor, in, revision)
	if exactTimedRosterReceipt(basis.prior, receipt) {
		return revision, nil
	}
	priorGame := protectedReadUint(basis.prior["roster_revision"])
	if len(basis.prior) != 0 {
		if !validRecordedTimedRoster(route, in.Account, basis.prior) {
			return 0, identity.ErrUnavailable
		}
		if priorGame >= in.GameRosterRevision {
			return 0, ErrTimedEventConflict
		}
	}
	member := canonicalGroupMember(route, basis.actor.Actor, in.DefinitionRevision, revision, in.Present, in.Subscribe)
	send := protectedGroupSendKey(route, in.Account)
	protectGroupActorRow(send, route, basis.actor.Actor, protectedGroupSendSchema)
	send["revision"], send["definition_revision"], send["member_revision"] = protectedUint(revision), protectedUint(in.DefinitionRevision), protectedUint(revision)
	send["allowed"] = &types.AttributeValueMemberBOOL{Value: in.Send}

	receiptWrite := privateSendCreate(o.table, receipt)
	if len(basis.prior) != 0 {
		conditions := privateExactCondition(o.table, groupRosterAppliedKey(route, in.Account), valueFields(basis.prior)).ConditionCheck
		receiptWrite.Put.ConditionExpression = conditions.ConditionExpression
		receiptWrite.Put.ExpressionAttributeNames = conditions.ExpressionAttributeNames
		receiptWrite.Put.ExpressionAttributeValues = conditions.ExpressionAttributeValues
	}
	lookup := timedEventViewerKey(route, in.Account, endsAt)
	viewChange := types.TransactWriteItem{Delete: &types.Delete{TableName: &o.table, Key: lookup}}
	if in.Subscribe {
		viewer := timedEventViewerKey(route, in.Account, endsAt)
		viewer["schema"], viewer["event"], viewer["revision"] = str(timedEventViewerSchema), str(route.ID().String()), protectedUint(revision)
		// The viewer row is disposable; the definition identity and membership proof are not.
		// 查看者候选记录可清理；活动标识和成员权限事实不能删除。
		viewer["ttl"] = protectedUint(protectedCleanupSecond(endsAt))
		viewChange = types.TransactWriteItem{Put: &types.Put{TableName: &o.table, Item: viewer}}
	}
	txn := []types.TransactWriteItem{
		o.writerCondition(),
		privateExactCondition(o.table, protectedGroupDefinitionKey(route), valueFields(timedEventDefinitionRow(basis.definition))),
		privateExactCondition(o.table, timedEventMetaKey(route), valueFields(o.meta(route, basis.label))),
		privateExactCondition(o.table, protectedBindingKey(o.scope.Tenant(), in.Account), valueFields(basis.bindingRow)),
		conditionalGroupMember(o.table, route, member, in.ExpectedMembership),
		{Put: &types.Put{TableName: &o.table, Item: send}},
		receiptWrite, viewChange,
	}
	out, err := o.client.TransactWriteItems(call, &dynamodb.TransactWriteItemsInput{TransactItems: txn}, singleAttempt)
	if call.Err() != nil {
		return 0, identity.ErrUnavailable
	}
	if err == nil && out != nil {
		return revision, nil
	}
	if !privateSendConditionFailed(err, len(txn)) {
		return 0, identity.ErrUnavailable
	}
	current, err := o.rosterBasis(call, route, in.Account)
	if err != nil {
		return 0, err
	}
	if current.definition.Revision() == in.DefinitionRevision && current.definition.Lifecycle() == channel.ChannelActive &&
		current.actor.Actor == basis.actor.Actor && exactTimedRosterReceipt(current.prior, receipt) {
		return revision, nil
	}
	return 0, ErrTimedEventConflict
}

type timedRosterBasis struct {
	definition channel.ChannelDefinition
	label      string
	actor      identity.SessionBinding
	bindingRow map[string]types.AttributeValue
	prior      map[string]types.AttributeValue
}

func (o *TimedEventControl) rosterBasis(ctx context.Context, route channel.RoutingKey, account identity.UserID) (timedRosterBasis, error) {
	var empty timedRosterBasis
	keys := []map[string]types.AttributeValue{
		timedEventWriterKey(o.scope, o.owner), protectedGroupDefinitionKey(route), timedEventMetaKey(route),
		protectedBindingKey(o.scope.Tenant(), account), groupRosterAppliedKey(route, account),
	}
	get := make([]types.TransactGetItem, 0, len(keys))
	for _, key := range keys {
		get = append(get, privateHistoryGet(o.table, key))
	}
	out, err := o.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: get}, singleAttempt)
	if err != nil || out == nil || len(out.Responses) != len(keys) || ctx.Err() != nil {
		return empty, identity.ErrUnavailable
	}
	if !o.validWriter(out.Responses[0].Item) || len(out.Responses[1].Item) == 0 || len(out.Responses[2].Item) == 0 {
		return empty, identity.ErrUnauthenticated
	}
	def, exact := decodeProtectedGroupDefinition(route, keys[1], out.Responses[1].Item)
	meta := out.Responses[2].Item
	label := getString(meta, "label")
	if !exact || !validTimedEventLabel(label) || !exactTimedRosterReceipt(meta, o.meta(route, label)) {
		return empty, identity.ErrUnauthenticated
	}
	bindingRow := out.Responses[3].Item
	actor, err := readProtectedBinding(bindingRow, keys[3])
	if err != nil || !actor.Active || actor.Actor.Account != account || actor.Actor.Tenant != o.scope.Tenant() || actor.Actor.World != o.scope.World() {
		return empty, identity.ErrUnauthenticated
	}
	return timedRosterBasis{definition: def, label: label, actor: actor, bindingRow: bindingRow, prior: out.Responses[4].Item}, nil
}

func timedRosterReceipt(route channel.RoutingKey, actor identity.ProtectedActor, in TimedEventRosterChange, revision uint64) map[string]types.AttributeValue {
	row := groupRosterAppliedKey(route, actor.Account)
	protectGroupActorRow(row, route, actor, timedEventRosterSchema)
	row["revision"], row["definition_revision"], row["roster_revision"] = protectedUint(revision), protectedUint(in.DefinitionRevision), protectedUint(in.GameRosterRevision)
	row["present"], row["subscribe"], row["send"] = &types.AttributeValueMemberBOOL{Value: in.Present}, &types.AttributeValueMemberBOOL{Value: in.Subscribe}, &types.AttributeValueMemberBOOL{Value: in.Send}
	return row
}

func validRecordedTimedRoster(route channel.RoutingKey, account identity.UserID, row map[string]types.AttributeValue) bool {
	present, pe := groupFlag(row, "present")
	subscribe, se := groupFlag(row, "subscribe")
	send, sa := groupFlag(row, "send")
	return len(row) == 17 && protectedExactKey(row, groupRosterAppliedKey(route, account)) &&
		exactGroupScope(row, route) && getString(row, "schema") == timedEventRosterSchema && getString(row, "account") == account.String() &&
		pe && se && sa && present == (subscribe || send) &&
		protectedReadUint(row["roster_revision"]) != 0 && protectedReadUint(row["revision"]) != 0 &&
		protectedReadUint(row["definition_revision"]) != 0 && protectedReadUint(row["generation"]) != 0 &&
		protectedReadUint(row["binding_revision"]) != 0
}

func exactTimedRosterReceipt(a, b map[string]types.AttributeValue) bool {
	if len(a) != len(b) || len(b) == 0 {
		return false
	}
	for field, want := range b {
		switch w := want.(type) {
		case *types.AttributeValueMemberS:
			if w == nil || getString(a, field) != w.Value {
				return false
			}
		case *types.AttributeValueMemberN:
			got, ok := a[field].(*types.AttributeValueMemberN)
			if !ok || got == nil || w == nil || got.Value != w.Value {
				return false
			}
		case *types.AttributeValueMemberBOOL:
			got, ok := groupFlag(a, field)
			if !ok || w == nil || got != w.Value {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func valueFields(in map[string]types.AttributeValue) map[string]types.AttributeValue {
	out := make(map[string]types.AttributeValue, len(in))
	for key, attr := range in {
		if key != "pk" && key != "sk" {
			out[key] = attr
		}
	}
	return out
}

func timedEventViewerPartition(scope channel.ChannelScope, account identity.UserID) string {
	return "timed-event-viewer#" + hash(scope.Tenant().String(), scope.World().String(), account.String())
}

func timedEventViewerKey(route channel.RoutingKey, account identity.UserID, expires time.Time) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": str(timedEventViewerPartition(route.Scope(), account)),
		"sk": str(fmt.Sprintf("END#%020d#%s", expires.UnixNano(), route.ID().String())),
	}
}
