package dynamo

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const (
	timedEventWriterSchema = "nexvox-timed-event-writer-v1"
	timedEventMetaSchema   = "nexvox-timed-event-meta-v1"
)

// ErrTimedEventConflict reports an authorized matching scope with conflicting arguments or revision.
// ErrTimedEventConflict 表示范围已授权，但请求参数或版本存在冲突。
var ErrTimedEventConflict = errors.New("timed event revision or intent conflict")

// TimedEventControl owns event definition transactions for one independently granted workload.
// TimedEventControl 为一个独立获准的工作负载管理活动定义事务。
type TimedEventControl struct {
	client SessionAuthorityClient
	table  string
	scope  channel.ChannelScope
	owner  message.ID
	epoch  uint64
}

// TimedEventCreate separates the stable request key, the presentation label and the visible interval.
// TimedEventCreate 分开保存稳定请求键、展示名称和可见时间窗口。
type TimedEventCreate struct {
	Retry     message.ID
	Label     string
	OpensAt   time.Time
	ExpiresAt time.Time
}

// TimedEventView is returned only once the writer has been checked for the exact event scope.
// TimedEventView 仅在写入方的确切活动范围通过校验后返回。
type TimedEventView struct {
	Definition channel.ChannelDefinition
	Label      string
}

// NewTimedEventControl requires an explicit table, scope and workload grant epoch.
// NewTimedEventControl 要求显式数据表、范围和工作负载授权代次。
func NewTimedEventControl(client SessionAuthorityClient, table string, scope channel.ChannelScope, owner message.ID, epoch uint64) (*TimedEventControl, error) {
	if client == nil || !validSessionAuthorityTable(table) || !scope.Valid() || owner.String() == "" || epoch == 0 {
		return nil, identity.ErrInvalidConfig
	}
	return &TimedEventControl{client: client, table: table, scope: scope, owner: owner, epoch: epoch}, nil
}

func timedEventWriterKey(scope channel.ChannelScope, owner message.ID) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": str("timed-event-writer#" + hash(scope.Tenant().String(), scope.World().String(), owner.String())),
		"sk": str("v1"),
	}
}

func (o *TimedEventControl) writerAttributes() map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"schema": str(timedEventWriterSchema), "tenant": str(o.scope.Tenant().String()),
		"world": str(o.scope.World().String()), "owner": str(o.owner.String()),
		"epoch": protectedUint(o.epoch), "enabled": &types.AttributeValueMemberBOOL{Value: true},
	}
}

func (o *TimedEventControl) writerCondition() types.TransactWriteItem {
	return privateExactCondition(o.table, timedEventWriterKey(o.scope, o.owner), o.writerAttributes())
}

func (o *TimedEventControl) validWriter(row map[string]types.AttributeValue) bool {
	enabled, valid := groupFlag(row, "enabled")
	return valid && enabled && len(row) == 8 && protectedExactKey(row, timedEventWriterKey(o.scope, o.owner)) &&
		getString(row, "schema") == timedEventWriterSchema && getString(row, "tenant") == o.scope.Tenant().String() &&
		getString(row, "world") == o.scope.World().String() && getString(row, "owner") == o.owner.String() && exactInboxNumber(row["epoch"], o.epoch)
}

func (o *TimedEventControl) admit(ctx context.Context, proof identity.WorkloadEvidence) (context.Context, context.CancelFunc, error) {
	if o == nil || ctx == nil {
		return nil, nil, identity.ErrUnavailable
	}
	now := time.Now()
	owner, until, ok := proof.EvidenceFor(o.scope, now)
	if !ok || owner != o.owner {
		return nil, nil, identity.ErrUnauthenticated
	}
	op, stop := context.WithDeadline(ctx, minPrivateTime(until, now.Add(requestBudget)))
	if op.Err() != nil {
		stop()
		return nil, nil, identity.ErrUnavailable
	}
	return op, stop, nil
}

func validTimedEventLabel(label string) bool {
	return label != "" && len(label) <= 128 && utf8.ValidString(label) &&
		label == strings.TrimSpace(label) && !strings.ContainsAny(label, "\r\n\x00")
}

func (o *TimedEventControl) routeForRetry(retry message.ID) (channel.RoutingKey, bool) {
	if retry.String() == "" {
		return channel.RoutingKey{}, false
	}
	raw := "event-" + hash(o.scope.Tenant().String(), o.scope.World().String(), o.owner.String(), retry.String())
	id, err := channel.ParseChannelID(raw)
	if err != nil {
		return channel.RoutingKey{}, false
	}
	return channel.NewRoutingKey(channel.KindEvent, o.scope, id)
}

func timedEventDefinitionRow(def channel.ChannelDefinition) map[string]types.AttributeValue {
	key, scope := def.Key(), def.Key().Scope()
	row := protectedGroupDefinitionKey(key)
	opens, ends, _ := def.EventWindow()
	row["schema"], row["tenant"], row["world"], row["channel"] = str(protectedEventDefinitionSchema), str(scope.Tenant().String()), str(scope.World().String()), str(key.ID().String())
	row["kind"], row["revision"] = protectedUint(uint64(key.Kind())), protectedUint(def.Revision())
	row["active"] = &types.AttributeValueMemberBOOL{Value: def.Lifecycle() == channel.ChannelActive}
	row["starts_ns"], row["ends_ns"] = protectedInt(opens.UnixNano()), protectedInt(ends.UnixNano())
	return row
}

func timedEventMetaKey(route channel.RoutingKey) map[string]types.AttributeValue {
	row := protectedGroupDefinitionKey(route)
	row["sk"] = str("EVENT-META#v1")
	return row
}

func (o *TimedEventControl) meta(route channel.RoutingKey, label string) map[string]types.AttributeValue {
	row := timedEventMetaKey(route)
	row["schema"], row["owner"], row["label"] = str(timedEventMetaSchema), str(o.owner.String()), str(label)
	row["tenant"], row["world"], row["channel"] = str(o.scope.Tenant().String()), str(o.scope.World().String()), str(route.ID().String())
	return row
}

func (o *TimedEventControl) read(ctx context.Context, route channel.RoutingKey) (TimedEventView, error) {
	if route.Kind() != channel.KindEvent || route.Scope() != o.scope || ctx.Err() != nil {
		return TimedEventView{}, identity.ErrUnauthenticated
	}
	writer, definition, data := timedEventWriterKey(o.scope, o.owner), protectedGroupDefinitionKey(route), timedEventMetaKey(route)
	out, err := o.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
		privateHistoryGet(o.table, writer), privateHistoryGet(o.table, definition), privateHistoryGet(o.table, data),
	}}, singleAttempt)
	if err != nil || out == nil || len(out.Responses) != 3 || ctx.Err() != nil {
		return TimedEventView{}, identity.ErrUnavailable
	}
	if !o.validWriter(out.Responses[0].Item) || len(out.Responses[1].Item) == 0 || len(out.Responses[2].Item) == 0 {
		return TimedEventView{}, identity.ErrUnauthenticated
	}
	def, valid := decodeProtectedGroupDefinition(route, definition, out.Responses[1].Item)
	meta := out.Responses[2].Item
	label := getString(meta, "label")
	if !valid || len(meta) != 8 || !protectedExactKey(meta, data) || getString(meta, "schema") != timedEventMetaSchema ||
		getString(meta, "tenant") != o.scope.Tenant().String() || getString(meta, "world") != o.scope.World().String() ||
		getString(meta, "channel") != route.ID().String() || !validTimedEventLabel(label) {
		return TimedEventView{}, identity.ErrUnavailable
	}
	if getString(meta, "owner") != o.owner.String() {
		return TimedEventView{}, identity.ErrUnauthenticated
	}
	return TimedEventView{Definition: def, Label: label}, nil
}

// Create commits an immutable identity, with exact authorized replay but no identity reuse.
// Create 提交不可变活动标识，允许确切授权重放但不重用身份。
func (o *TimedEventControl) Create(ctx context.Context, proof identity.WorkloadEvidence, request TimedEventCreate) (TimedEventView, error) {
	op, stop, err := o.admit(ctx, proof)
	if err != nil {
		return TimedEventView{}, err
	}
	defer stop()
	route, valid := o.routeForRetry(request.Retry)
	def, exact := channel.NewTimedEventDefinition(route, 1, channel.ChannelActive, request.OpensAt, request.ExpiresAt)
	if !valid || !exact || !validTimedEventLabel(request.Label) || request.OpensAt.UnixNano() <= 0 ||
		request.ExpiresAt.UnixNano() <= request.OpensAt.UnixNano() {
		return TimedEventView{}, identity.ErrInvalidConfig
	}
	now := time.Now()
	if request.OpensAt.After(now.Add(channel.MaxEventWindow)) || !now.Before(request.ExpiresAt) {
		return o.replay(op, route, request)
	}
	writes := []types.TransactWriteItem{
		o.writerCondition(), privateSendCreate(o.table, timedEventDefinitionRow(def)), privateSendCreate(o.table, o.meta(route, request.Label)),
	}
	resp, err := o.client.TransactWriteItems(op, &dynamodb.TransactWriteItemsInput{TransactItems: writes}, singleAttempt)
	if op.Err() != nil {
		return TimedEventView{}, identity.ErrUnavailable
	}
	if err == nil && resp != nil {
		return TimedEventView{Definition: def, Label: request.Label}, nil
	}
	if privateSendConditionFailed(err, len(writes)) {
		return o.replay(op, route, request)
	}
	return TimedEventView{}, identity.ErrUnavailable
}

func (o *TimedEventControl) replay(ctx context.Context, route channel.RoutingKey, request TimedEventCreate) (TimedEventView, error) {
	existing, err := o.read(ctx, route)
	if err != nil {
		return TimedEventView{}, err
	}
	from, until, _ := existing.Definition.EventWindow()
	if !from.Equal(request.OpensAt) || !until.Equal(request.ExpiresAt) || existing.Label != request.Label {
		return TimedEventView{}, ErrTimedEventConflict
	}
	return existing, nil
}

// Get performs a current point read without exposing an event controlled by another workload.
// Get 读取当前活动，同时隐藏由其他工作负载控制的活动。
func (o *TimedEventControl) Get(ctx context.Context, proof identity.WorkloadEvidence, route channel.RoutingKey) (TimedEventView, error) {
	op, stop, err := o.admit(ctx, proof)
	if err != nil {
		return TimedEventView{}, err
	}
	defer stop()
	return o.read(op, route)
}

// Archive advances exactly one revision and preserves the immutable identity as a tombstone.
// Archive 只推进一个确切版本，并以墓碑方式保留不可变活动标识。
func (o *TimedEventControl) Archive(ctx context.Context, proof identity.WorkloadEvidence, route channel.RoutingKey, expected uint64) (TimedEventView, error) {
	op, stop, err := o.admit(ctx, proof)
	if err != nil {
		return TimedEventView{}, err
	}
	defer stop()
	if expected == 0 || expected == math.MaxUint64 {
		return TimedEventView{}, identity.ErrInvalidConfig
	}
	before, err := o.read(op, route)
	if err != nil {
		return TimedEventView{}, err
	}
	current := before.Definition
	if current.Lifecycle() == channel.ChannelArchived && current.Revision() == expected+1 {
		return before, nil
	}
	if current.Revision() != expected || current.Lifecycle() != channel.ChannelActive {
		return TimedEventView{}, ErrTimedEventConflict
	}
	start, end, _ := current.EventWindow()
	after, _ := channel.NewTimedEventDefinition(route, expected+1, channel.ChannelArchived, start, end)
	old := timedEventDefinitionRow(current)
	delete(old, "pk")
	delete(old, "sk")
	exact := privateExactCondition(o.table, protectedGroupDefinitionKey(route), old).ConditionCheck
	writes := []types.TransactWriteItem{
		o.writerCondition(),
		{Put: &types.Put{TableName: &o.table, Item: timedEventDefinitionRow(after), ConditionExpression: exact.ConditionExpression,
			ExpressionAttributeNames: exact.ExpressionAttributeNames, ExpressionAttributeValues: exact.ExpressionAttributeValues}},
	}
	out, err := o.client.TransactWriteItems(op, &dynamodb.TransactWriteItemsInput{TransactItems: writes}, singleAttempt)
	if op.Err() != nil {
		return TimedEventView{}, identity.ErrUnavailable
	}
	if err == nil && out != nil {
		return TimedEventView{Definition: after, Label: before.Label}, nil
	}
	if privateSendConditionFailed(err, len(writes)) {
		fresh, err := o.read(op, route)
		if err != nil {
			return TimedEventView{}, err
		}
		if fresh.Definition.Lifecycle() == channel.ChannelArchived && fresh.Definition.Revision() == expected+1 {
			return fresh, nil
		}
		return TimedEventView{}, ErrTimedEventConflict
	}
	return TimedEventView{}, identity.ErrUnavailable
}
