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

// StatusRoster authorizes the viewer and every returned actor in one bounded event snapshot.
// StatusRoster 以一次有界活动快照授权查看者及每个返回主体。
func (g *ProtectedGroupSubscription) StatusRoster(ctx context.Context, viewer identity.ProtectedActor, route channel.RoutingKey,
	accounts []identity.UserID,
) ([]identity.RosterStatusSubject, error) {
	if g == nil || ctx == nil {
		return nil, identity.ErrUnavailable
	}
	if !route.Valid() || route.Kind() != channel.KindEvent || !protectedActorValid(viewer) ||
		route.Scope().Tenant() != viewer.Tenant || route.Scope().World() != viewer.World ||
		len(accounts) == 0 || len(accounts) > identity.MaxRosterStatusSubjects {
		return nil, identity.ErrUnauthenticated
	}
	call, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	keys := []map[string]types.AttributeValue{protectedGroupDefinitionKey(route), protectedBindingKey(viewer.Tenant, viewer.Account), protectedGroupMemberKey(route, viewer.Account)}
	index := make(map[identity.UserID]int, len(accounts)+1)
	index[viewer.Account] = 1
	seen := make(map[identity.UserID]bool, len(accounts))
	for _, a := range accounts {
		if a.String() == "" || seen[a] {
			return nil, identity.ErrUnauthenticated
		}
		seen[a] = true
		if _, exists := index[a]; !exists {
			index[a] = len(keys)
			keys = append(keys, protectedBindingKey(viewer.Tenant, a), protectedGroupMemberKey(route, a))
		}
	}
	gets := make([]types.TransactGetItem, 0, len(keys))
	for _, k := range keys {
		gets = append(gets, privateHistoryGet(g.table, k))
	}
	resp, err := g.client.TransactGetItems(call, &dynamodb.TransactGetItemsInput{TransactItems: gets}, singleAttempt)
	if err != nil || resp == nil || len(resp.Responses) != len(keys) || call.Err() != nil {
		return nil, identity.ErrUnavailable
	}
	defined, exact := decodeProtectedGroupDefinition(route, keys[0], resp.Responses[0].Item)
	now := time.Now()
	if !exact || !defined.ActiveAt(now) {
		return nil, identity.ErrUnauthenticated
	}
	_, until, _ := defined.EventWindow()
	read := func(a identity.UserID) (identity.RosterStatusSubject, error) {
		var empty identity.RosterStatusSubject
		i := index[a]
		binding, err := readProtectedBinding(resp.Responses[i].Item, keys[i])
		if errors.Is(err, identity.ErrNoBinding) || len(resp.Responses[i+1].Item) == 0 {
			return empty, identity.ErrUnauthenticated
		}
		if err != nil {
			return empty, identity.ErrUnavailable
		}
		actor := binding.Actor
		if !binding.Active || !now.Before(binding.ValidUntil) || actor.Account != a || actor.Tenant != viewer.Tenant || actor.World != viewer.World {
			return empty, identity.ErrUnauthenticated
		}
		member, valid := decodeProtectedGroupMember(route, actor, keys[i+1], resp.Responses[i+1].Item)
		if !valid || !member.current(actor, defined.Revision()) || !member.subscribe {
			return empty, identity.ErrUnauthenticated
		}
		return identity.RosterStatusSubject{Actor: actor, Version: channel.GroupMembershipVersion{
			Definition: defined.Revision(), Member: member.revision, EventUntil: until,
		}}, nil
	}
	caller, err := read(viewer.Account)
	if err != nil || caller.Actor != viewer {
		if errors.Is(err, identity.ErrUnavailable) {
			return nil, err
		}
		return nil, identity.ErrUnauthenticated
	}
	out := make([]identity.RosterStatusSubject, 0, len(accounts))
	for _, a := range accounts {
		subject, err := read(a)
		if errors.Is(err, identity.ErrUnauthenticated) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, subject)
	}
	if call.Err() != nil {
		return nil, identity.ErrUnavailable
	}
	if !defined.ActiveAt(time.Now()) {
		return nil, identity.ErrUnauthenticated
	}
	return out, nil
}
