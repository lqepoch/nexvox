package dynamo

import (
	"context"
	"errors"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/durablehistory"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

const protectedWorldHistoryGrantSchema = "nexvox-protected-world-history-read-v1"

func protectedWorldHistoryGrantKey(route channel.WorldChannelKey) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": protectedS("world-history#" + hash(route.Tenant().String(), route.World().String(), route.Channel().String())),
		"sk": protectedS("v1"),
	}
}

func protectedWorldHistoryGrantRevision(row map[string]types.AttributeValue, route channel.WorldChannelKey) uint64 {
	revision := protectedReadUint(row["revision"])
	flag, on := row["allow_history"].(*types.AttributeValueMemberBOOL)
	if len(row) != 8 || !protectedExactKey(row, protectedWorldHistoryGrantKey(route)) ||
		getString(row, "schema") != protectedWorldHistoryGrantSchema ||
		getString(row, "tenant") != route.Tenant().String() || getString(row, "world") != route.World().String() ||
		getString(row, "channel") != route.Channel().String() || !on || flag == nil || !flag.Value {
		return 0
	}
	return revision
}

type ownedSnapshotClient interface {
	HistoryQueryClient
	HistoryBatchClient
	worldSubscriptionReader
}

// NewOwnedWorldSnapshotReader composes the existing durable history pipeline for a sealed World session.
// NewOwnedWorldSnapshotReader 为密封的世界频道会话组装现有持久历史流程。
// The trusted owner must supply indexed coverage. This builder does not prove coverage or mount an endpoint.
// 可信所有者必须提供已建索引的覆盖区间。构建器不证明覆盖，也不挂载端点。
func NewOwnedWorldSnapshotReader(client ownedSnapshotClient, authority, messages string, ref identity.SessionReference,
	layout HistoryLayout, covered HistoryWindow,
) (*durablehistory.Reader, error) {
	if client == nil || !validSessionAuthorityTable(authority) || !validTable(messages) || authority == messages ||
		!layout.valid() || layout.AudienceRevision == 0 || layout.Epoch != 1 || layout.Shards != 4 {
		return nil, history.ErrUnavailable
	}
	if _, err := layout.Plan(covered, HistoryAnchor{}, 1); err != nil {
		return nil, history.ErrUnavailable
	}
	initial, sealed := ref.Initial()
	if !sealed || initial.Actor.Tenant != layout.Route.Tenant() || initial.Actor.World != layout.Route.World() {
		return nil, history.ErrNotFound
	}
	pointers, err := NewHistoryReader(client, messages)
	if err != nil {
		return nil, history.ErrUnavailable
	}
	bodies, err := NewHistoryHydrator(client, messages)
	if err != nil {
		return nil, history.ErrUnavailable
	}
	ports := ownedSnapshotPorts{layout: layout, pointers: pointers, bodies: bodies}
	verified := &ownedSnapshotAuthority{client: client, authority: authority, messages: messages, ref: ref, layout: layout, covered: covered}
	return durablehistory.New([]channel.WorldChannelKey{layout.Route}, verified, ports, ports, time.Now)
}

type ownedSnapshotPorts struct {
	layout   HistoryLayout
	pointers *HistoryReader
	bodies   *HistoryHydrator
}

func (p ownedSnapshotPorts) Candidates(ctx context.Context, scope durablehistory.Scope, window history.Filter, anchor history.Anchor, limit uint32) ([]durablehistory.Candidate, error) {
	if scope.Route != p.layout.Route || scope.Binding.Epoch != p.layout.Epoch || limit > ownedSnapshotPageLimit {
		return nil, history.ErrUnavailable
	}
	rows, err := p.pointers.Candidates(ctx, p.layout, HistoryWindow(window), HistoryAnchor(anchor), limit)
	if err != nil {
		return nil, err
	}
	result := make([]durablehistory.Candidate, len(rows))
	for i, row := range rows {
		result[i] = durablehistory.Candidate(row)
	}
	return result, nil
}

func (p ownedSnapshotPorts) Hydrate(ctx context.Context, route channel.WorldChannelKey, candidates []durablehistory.Candidate) ([]message.Envelope, error) {
	if route != p.layout.Route || len(candidates) > ownedSnapshotPageLimit+1 {
		return nil, history.ErrUnavailable
	}
	rows := make([]HistoryCandidate, len(candidates))
	for i, candidate := range candidates {
		rows[i] = HistoryCandidate(candidate)
	}
	return p.bodies.HydrateProtectedAudience(ctx, p.layout, rows)
}

const ownedSnapshotPageLimit = 24

type ownedSnapshotAuthority struct {
	client              worldSubscriptionReader
	authority, messages string
	ref                 identity.SessionReference
	layout              HistoryLayout
	covered             HistoryWindow
}

func (a *ownedSnapshotAuthority) Authorize(ctx context.Context, actor history.Actor, route channel.WorldChannelKey) (durablehistory.Scope, error) {
	return a.check(ctx, actor, route, nil)
}

func (a *ownedSnapshotAuthority) Recheck(ctx context.Context, actor history.Actor, original durablehistory.Scope,
	candidates []durablehistory.Candidate,
) (durablehistory.Scope, error) {
	scope, err := a.check(ctx, actor, original.Route, candidates)
	if err != nil {
		return durablehistory.Scope{}, err
	}
	if scope != original {
		return durablehistory.Scope{}, history.ErrNotFound
	}
	return scope, nil
}

func (a *ownedSnapshotAuthority) check(ctx context.Context, actor history.Actor, route channel.WorldChannelKey,
	candidates []durablehistory.Candidate,
) (durablehistory.Scope, error) {
	empty := durablehistory.Scope{}
	if ctx == nil || ctx.Err() != nil || route != a.layout.Route || len(candidates) > ownedSnapshotPageLimit+1 {
		return empty, history.ErrUnavailable
	}
	proof, err := a.ref.WorldHistoryFence(ctx, route)
	lookup, issued, until, sealed := proof.StorageSnapshot(route)
	if errors.Is(err, identity.ErrUnauthenticated) || (err == nil && (!sealed || issued.Actor.Tenant != actor.Tenant || issued.Actor.Character.String() != actor.Subject)) {
		return empty, history.ErrNotFound
	}
	if err != nil || !time.Now().Before(until) {
		return empty, history.ErrUnavailable
	}
	ctx, stop := context.WithDeadline(ctx, until)
	defer stop()
	digest, tenant, account := lookup.Keys()
	sessionKey, bindingKey := protectedSessionKey(digest), protectedBindingKey(tenant, account)
	audienceKey, grantKey := protectedWorldSubscriptionKey(route), protectedWorldHistoryGrantKey(route)
	reads := make([]types.TransactGetItem, 0, 4+len(candidates))
	for _, key := range []map[string]types.AttributeValue{sessionKey, bindingKey, audienceKey, grantKey} {
		reads = append(reads, types.TransactGetItem{Get: &types.Get{TableName: &a.authority, Key: key}})
	}
	for _, candidate := range candidates {
		key, _ := protectedWorldAddresses(tenant, candidate.ID)
		reads = append(reads, types.TransactGetItem{Get: &types.Get{
			TableName: &a.messages, Key: map[string]types.AttributeValue{"pk": str(key), "sk": str(messageSK)},
			ProjectionExpression: aws.String("#pk,#sk,#s,#t,#w,#c,#id,#at,#r"),
			ExpressionAttributeNames: map[string]string{"#pk": "pk", "#sk": "sk", "#s": "schema", "#t": "tenant", "#w": "world",
				"#c": "channel", "#id": "message_id", "#at": "accepted_at", "#r": "audience_revision"},
		}})
	}
	result, err := a.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: reads}, singleAttempt)
	if err != nil || result == nil || len(result.Responses) != len(reads) || ctx.Err() != nil || !time.Now().Before(until) {
		return empty, history.ErrUnavailable
	}
	seen, sessionErr := readIssuedSession(result.Responses[0].Item, sessionKey)
	binding, bindingErr := readProtectedBinding(result.Responses[1].Item, bindingKey)
	audience, audienceErr := readProtectedWorldAudience(result.Responses[2].Item, route, audienceKey)
	if sessionErr != nil || bindingErr != nil || audienceErr != nil ||
		seen != issued || !binding.Active || binding.Actor != issued.Actor || binding.ValidUntil.Before(until) ||
		!audience.Enabled || audience.Revision != a.layout.AudienceRevision {
		return empty, history.ErrNotFound
	}
	revision := protectedWorldHistoryGrantRevision(result.Responses[3].Item, route)
	if revision == 0 {
		return empty, history.ErrNotFound
	}
	for i, candidate := range candidates {
		row := result.Responses[4+i].Item
		key, _ := protectedWorldAddresses(tenant, candidate.ID)
		if len(row) != 9 || getString(row, "pk") != key || getString(row, "sk") != messageSK ||
			getString(row, "schema") != protectedAudienceMessageSchema || getString(row, "tenant") != tenant.String() ||
			getString(row, "world") != route.World().String() || getString(row, "channel") != route.Channel().String() ||
			getString(row, "message_id") != candidate.ID.String() || getString(row, "accepted_at") != candidate.AcceptedAt.UTC().Format(time.RFC3339Nano) ||
			protectedReadUint(row["audience_revision"]) != audience.Revision {
			return empty, history.ErrNotFound
		}
	}
	return durablehistory.Scope{Route: route, Binding: durablehistory.Binding{Revision: revision, Epoch: a.layout.Epoch},
		Retained: history.Filter(a.covered)}, nil
}
