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
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const (
	protectedGroupDefinitionSchema = "nexvox-typed-group-definition-v1"
	protectedEventDefinitionSchema = "nexvox-typed-event-definition-v1"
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
	case channel.KindGuild, channel.KindAlliance, channel.KindParty, channel.KindRaid, channel.KindEvent:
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

func protectedDefinitionSchema(kind channel.ChannelKind) string {
	if kind == channel.KindEvent {
		return protectedEventDefinitionSchema
	}
	return protectedGroupDefinitionSchema
}

func exactEventTimestamp(value types.AttributeValue) (time.Time, bool) {
	n, ok := value.(*types.AttributeValueMemberN)
	if !ok || n == nil {
		return time.Time{}, false
	}
	v, err := strconv.ParseInt(n.Value, 10, 64)
	if err != nil || v <= 0 || n.Value != strconv.FormatInt(v, 10) {
		return time.Time{}, false
	}
	return time.Unix(0, v).UTC(), true
}

func decodeProtectedGroupDefinition(route channel.RoutingKey, key map[string]types.AttributeValue, row map[string]types.AttributeValue) (channel.ChannelDefinition, bool) {
	base := 9
	if route.Kind() == channel.KindEvent {
		base += 2
	}
	active, activeOK := groupFlag(row, "active")
	revision := protectedReadUint(row["revision"])
	if len(row) != base || !protectedExactKey(row, key) || getString(row, "schema") != protectedDefinitionSchema(route.Kind()) ||
		!exactGroupScope(row, route) || revision == 0 || !activeOK {
		return channel.ChannelDefinition{}, false
	}
	state := channel.ChannelArchived
	if active {
		state = channel.ChannelActive
	}
	if route.Kind() != channel.KindEvent {
		return channel.NewChannelDefinition(route, revision, state)
	}
	start, so := exactEventTimestamp(row["starts_ns"])
	end, eo := exactEventTimestamp(row["ends_ns"])
	if !so || !eo {
		return channel.ChannelDefinition{}, false
	}
	return channel.NewTimedEventDefinition(route, revision, state, start, end)
}

type protectedGroupMember struct {
	revision, definition uint64
	generation, binding  uint64
	present, subscribe   bool
}

func decodeProtectedGroupMember(route channel.RoutingKey, actor identity.ProtectedActor, key, row map[string]types.AttributeValue) (protectedGroupMember, bool) {
	present, presentOK := groupFlag(row, "present")
	subscribe, subscribeOK := groupFlag(row, "subscribe")
	member := protectedGroupMember{
		revision: protectedReadUint(row["revision"]), definition: protectedReadUint(row["definition_revision"]),
		generation: protectedReadUint(row["generation"]), binding: protectedReadUint(row["binding_revision"]),
		present: present, subscribe: subscribe,
	}
	ok := len(row) == 15 && protectedExactKey(row, key) && getString(row, "schema") == protectedGroupMemberSchema &&
		exactGroupScope(row, route) && getString(row, "account") == actor.Account.String() &&
		getString(row, "character") == actor.Character.String() && presentOK && subscribeOK &&
		member.generation != 0 && member.binding != 0 && member.revision != 0 && member.definition != 0
	return member, ok
}

func (m protectedGroupMember) current(actor identity.ProtectedActor, definition uint64) bool {
	return m.present && m.definition == definition && m.generation == uint64(actor.Generation) && m.binding == actor.Revision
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
	return g.observe(ctx, actor, route, false, nil)
}

// AuthorizeSend inspects independent send authority together with the exact current group membership.
// AuthorizeSend 将独立发送权威与当前确切群组成员关系一起核验。
func (g *ProtectedGroupSubscription) AuthorizeSend(ctx context.Context, actor identity.ProtectedActor, route channel.RoutingKey) error {
	_, err := g.ObserveSend(ctx, actor, route)
	return err
}

// ObserveSend carries the hard definition deadline with an independent authorized send decision.
// ObserveSend 将定义的硬截止时间与独立的发送授权一起返回。
func (g *ProtectedGroupSubscription) ObserveSend(ctx context.Context, actor identity.ProtectedActor, route channel.RoutingKey) (channel.GroupMembershipVersion, error) {
	return g.observe(ctx, actor, route, true, nil)
}

func (g *ProtectedGroupSubscription) observe(ctx context.Context, actor identity.ProtectedActor, route channel.RoutingKey, send bool, details *TimedEventView) (channel.GroupMembershipVersion, error) {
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
	if details != nil {
		if route.Kind() != channel.KindEvent {
			return zero, identity.ErrUnauthenticated
		}
		keys = append(keys, timedEventMetaKey(route))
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
	defined, exact := decodeProtectedGroupDefinition(route, keys[1], definition)
	if !exact {
		return zero, identity.ErrUnavailable
	}
	revision := defined.Revision()

	current, exact := decodeProtectedGroupMember(route, actor, keys[2], member)
	if !exact {
		return zero, identity.ErrUnavailable
	}
	if !defined.ActiveAt(now) || !current.current(actor, revision) || !send && !current.subscribe {
		return zero, identity.ErrUnauthenticated
	}
	memberRevision := current.revision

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
	var label string
	if details != nil {
		meta := out.Responses[len(out.Responses)-1].Item
		label = getString(meta, "label")
		owner, ownerErr := message.ParseID(getString(meta, "owner"))
		if ownerErr != nil || owner.String() == "" || len(meta) != 8 || !protectedExactKey(meta, timedEventMetaKey(route)) ||
			getString(meta, "schema") != timedEventMetaSchema || !validTimedEventLabel(label) ||
			getString(meta, "tenant") != scope.Tenant().String() || getString(meta, "world") != scope.World().String() ||
			getString(meta, "channel") != route.ID().String() {
			return zero, identity.ErrUnavailable
		}
	}

	now = time.Now()
	if ctx.Err() != nil || !now.Before(until) {
		return zero, identity.ErrUnavailable
	}
	if !defined.ActiveAt(now) {
		return zero, identity.ErrUnauthenticated
	}
	if details != nil {
		*details = TimedEventView{Definition: defined, Label: label}
	}
	_, eventUntil, _ := defined.EventWindow()
	return channel.GroupMembershipVersion{Definition: revision, Member: memberRevision, EventUntil: eventUntil}, nil
}
