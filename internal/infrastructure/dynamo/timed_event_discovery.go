package dynamo

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

type timedEventQueryClient interface {
	Query(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
	protectedGroupReader
}

// TimedEventDiscovery reads a bounded active-event window; its viewer index is never authority.
// TimedEventDiscovery 读取有界活动窗口；查看者索引不是权限来源。
type TimedEventDiscovery struct {
	client timedEventQueryClient
	member *ProtectedGroupSubscription
	scope  channel.ChannelScope
}

// TimedEventWindow reports a bounded view, not a player's complete list of events.
// TimedEventWindow 返回有界视图，并不代表玩家完整的活动列表。
type TimedEventWindow struct {
	Events  []TimedEventView
	Partial bool
}

// NewTimedEventDiscovery uses the existing coherent membership owner for every visible row.
// NewTimedEventDiscovery 为每条可见记录复现现有成员权限所有者的一致性检查。
func NewTimedEventDiscovery(client timedEventQueryClient, table string, scope channel.ChannelScope) (*TimedEventDiscovery, error) {
	if !scope.Valid() {
		return nil, identity.ErrInvalidConfig
	}
	reader, err := NewProtectedGroupSubscription(table, client)
	if err != nil {
		return nil, err
	}
	return &TimedEventDiscovery{client: client, member: reader, scope: scope}, nil
}

func (d *TimedEventDiscovery) viewer(ctx context.Context, ref identity.SessionReference) (identity.ActiveSession, error) {
	if d == nil || ctx == nil {
		return identity.ActiveSession{}, identity.ErrUnavailable
	}
	active, err := ref.Revalidate(ctx)
	if err != nil {
		return identity.ActiveSession{}, err
	}
	if active.Actor.Tenant != d.scope.Tenant() || active.Actor.World != d.scope.World() {
		return identity.ActiveSession{}, identity.ErrUnauthenticated
	}
	return active, nil
}

// Get authorizes an exact route atomically with its current definition and player membership.
// Get 在同一事务内验证确切路由、当前活动定义和玩家成员关系。
func (d *TimedEventDiscovery) Get(ctx context.Context, ref identity.SessionReference, route channel.RoutingKey) (TimedEventView, error) {
	if d == nil || route.Kind() != channel.KindEvent || route.Scope() != d.scope {
		return TimedEventView{}, identity.ErrUnauthenticated
	}
	active, err := d.viewer(ctx, ref)
	if err != nil {
		return TimedEventView{}, err
	}
	var view TimedEventView
	call, stop := context.WithDeadline(ctx, active.ExpiresAt)
	defer stop()
	if _, err := d.member.observe(call, active.Actor, route, false, &view); err != nil {
		return TimedEventView{}, err
	}
	again, err := d.viewer(call, ref)
	if err != nil || active.Actor != again.Actor || !view.Definition.ActiveAt(time.Now()) {
		return TimedEventView{}, identity.ErrUnauthenticated
	}
	return view, nil
}

// List shows up to six current events from at most sixteen candidates, soonest end first.
// List 从最多十六条候选记录中展示最多六项当前活动，按结束时间升序。
func (d *TimedEventDiscovery) List(ctx context.Context, ref identity.SessionReference) (TimedEventWindow, error) {
	active, err := d.viewer(ctx, ref)
	if err != nil {
		return TimedEventWindow{}, err
	}
	call, stop := context.WithDeadline(ctx, minPrivateTime(active.ExpiresAt, time.Now().Add(2*time.Second)))
	defer stop()
	const maxCandidates, maxResults = 16, 6
	now := time.Now()
	user := active.Actor.Account
	out, err := d.client.Query(call, &dynamodb.QueryInput{
		TableName: &d.member.table, ConsistentRead: aws.Bool(true), Limit: aws.Int32(maxCandidates),
		KeyConditionExpression: aws.String("pk=:viewer AND sk>:cutoff"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":viewer": str(timedEventViewerPartition(d.scope, user)),
			":cutoff": str(fmt.Sprintf("END#%020d#~", now.UnixNano())),
		},
	}, singleAttempt)
	if err != nil || out == nil || len(out.Items) > maxCandidates || call.Err() != nil {
		return TimedEventWindow{}, identity.ErrUnavailable
	}
	page := TimedEventWindow{Events: []TimedEventView{}, Partial: len(out.LastEvaluatedKey) > 0}
	for _, row := range out.Items {
		route, decodeErr := channel.ParseWorldRoutingKey(channel.KindEvent, d.scope.Tenant().String(), d.scope.World().String(), getString(row, "event"))
		if len(row) != 6 || decodeErr != nil || getString(row, "schema") != timedEventViewerSchema || protectedReadUint(row["revision"]) == 0 {
			return TimedEventWindow{}, identity.ErrUnavailable
		}
		var view TimedEventView
		current, err := d.member.observe(call, active.Actor, route, false, &view)
		if errors.Is(err, identity.ErrUnauthenticated) {
			continue
		}
		if err != nil {
			return TimedEventWindow{}, err
		}
		_, endsAt, valid := view.Definition.EventWindow()
		if !valid || !protectedExactKey(row, timedEventViewerKey(route, user, endsAt)) ||
			!exactInboxNumber(row["ttl"], protectedCleanupSecond(endsAt)) {
			return TimedEventWindow{}, identity.ErrUnavailable
		}
		if current.Member != protectedReadUint(row["revision"]) || !view.Definition.ActiveAt(time.Now()) {
			continue
		}
		if len(page.Events) == maxResults {
			page.Partial = true
			break
		}
		page.Events = append(page.Events, view)
	}
	again, err := d.viewer(call, ref)
	if err != nil || active.Actor != again.Actor || call.Err() != nil {
		return TimedEventWindow{}, identity.ErrUnavailable
	}
	at := time.Now()
	page.Events = slicesLiveEvents(page.Events, at)
	return page, nil
}

func slicesLiveEvents(items []TimedEventView, at time.Time) []TimedEventView {
	out := items[:0]
	for _, item := range items {
		if item.Definition.ActiveAt(at) {
			out = append(out, item)
		}
	}
	return out
}
