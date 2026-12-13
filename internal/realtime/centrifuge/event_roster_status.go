package centrifuge

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"slices"
	"time"

	upstream "github.com/centrifugal/centrifuge"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/rosterstatus"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const (
	eventRosterSurvey   = "nexvox_event_roster_observation_v1"
	maxEventRosterBytes = 8192
)

type eventRosterRequest struct {
	Actors []selfConnectionRequest `json:"actors"`
}

type eventRosterAnswer struct {
	Connected uint8 `json:"connected"`
	Partial   bool  `json:"partial,omitempty"`
}

func (cc *connectionControl) serveRosterObservation(raw []byte) upstream.SurveyReply {
	if cc.closed.Load() || len(raw) == 0 || len(raw) > maxEventRosterBytes {
		return upstream.SurveyReply{Code: 1}
	}
	var req eventRosterRequest
	if jsonv2.Unmarshal(raw, &req, jsonv2.RejectUnknownMembers(true)) != nil ||
		len(req.Actors) == 0 || len(req.Actors) > identity.MaxRosterStatusSubjects {
		return upstream.SurveyReply{Code: 1}
	}
	clock := time.Now()
	first := req.Actors[0]
	seen := make(map[string]bool, len(req.Actors))
	for _, actor := range req.Actors {
		if actor.Target != "" || actor.Tenant != first.Tenant || actor.World != first.World || actor.Deadline != first.Deadline ||
			seen[actor.Account] || !actor.valid(clock) {
			return upstream.SurveyReply{Code: 1}
		}
		seen[actor.Account] = true
	}
	var answer eventRosterAnswer
	for i, actor := range req.Actors {
		user := namespacedUserID(Subject{TenantID: actor.Tenant, UserID: actor.Character})
		peers := cc.node.Hub().UserConnections(user)
		if len(peers) > maxNodeConnections {
			answer.Partial = true
			continue
		}
		for _, peer := range peers {
			if _, valid := observedControlPeer(peer, actor); valid {
				answer.Connected |= 1 << uint8(i)
				break
			}
		}
	}
	if cc.closed.Load() || !time.Now().Before(time.UnixMilli(first.Deadline)) {
		return upstream.SurveyReply{Code: 1}
	}
	data, err := json.Marshal(answer)
	if err != nil {
		return upstream.SurveyReply{Code: 1}
	}
	return upstream.SurveyReply{Data: data}
}

func (cc *connectionControl) rosterConnections(ctx context.Context, facts []identity.RosterStatusSubject) (uint8, bool) {
	if len(facts) == 0 {
		return 0, true
	}
	before, err := cc.node.Info()
	if err != nil || len(before.Nodes) == 0 || len(before.Nodes) > maxConnectionNodes {
		return 0, false
	}
	ids := knownConnectionNodes(before)
	var connected uint8
	complete := true
	allowed := (1 << uint(len(facts))) - 1
	for _, id := range ids {
		if ctx.Err() != nil {
			return 0, false
		}
		call, stop := context.WithTimeout(ctx, 200*time.Millisecond)
		end, _ := call.Deadline()
		req := eventRosterRequest{Actors: make([]selfConnectionRequest, 0, len(facts))}
		for _, f := range facts {
			actor := f.Actor
			req.Actors = append(req.Actors, selfConnectionRequest{
				Tenant: actor.Tenant.String(), Account: actor.Account.String(), Character: actor.Character.String(),
				World: actor.World.String(), Generation: uint64(actor.Generation), Revision: actor.Revision, Deadline: end.UnixMilli(),
			})
		}
		payload, err := json.Marshal(req)
		if err != nil || len(payload) > maxEventRosterBytes {
			stop()
			return 0, false
		}
		replies, err := cc.node.Survey(call, eventRosterSurvey, payload, id)
		stop()
		reply, got := replies[id]
		var observed eventRosterAnswer
		if err != nil || !got || len(replies) != 1 || reply.Code != 0 || len(reply.Data) > 64 ||
			jsonv2.Unmarshal(reply.Data, &observed, jsonv2.RejectUnknownMembers(true)) != nil ||
			int(observed.Connected)&^allowed != 0 || observed.Partial {
			complete = false
			continue
		}
		connected |= observed.Connected
	}
	after, err := cc.node.Info()
	return connected, complete && ctx.Err() == nil && err == nil && slices.Equal(ids, knownConnectionNodes(after))
}

// EventRosterStatus reports only members whose current authority survives the observation.
// EventRosterStatus 仅报告在观测结束时仍有当前查看权限的成员。
func (a *Adapter) EventRosterStatus(ctx context.Context, credential string, route channel.RoutingKey, targets []identity.UserID) ([]rosterstatus.Member, error) {
	if a == nil || ctx == nil || a.draining.Load() || a.eventRoster == nil || a.connections == nil || a.connections.closed.Load() {
		return nil, identity.ErrUnavailable
	}
	if _, ok := a.ownedGroup.wireFor(route); !ok || route.Kind() != channel.KindEvent || len(targets) == 0 ||
		len(targets) > identity.MaxRosterStatusSubjects {
		return nil, identity.ErrUnauthenticated
	}
	select {
	case a.connections.rosterLocal <- struct{}{}:
		defer func() { <-a.connections.rosterLocal }()
	default:
		return nil, identity.ErrUnavailable
	}
	owner, done := a.eventRoster.acquire()
	if owner == nil {
		return nil, identity.ErrUnavailable
	}
	defer done()
	call, cancel := context.WithTimeout(ctx, 1800*time.Millisecond)
	defer cancel()
	unlink := context.AfterFunc(owner, cancel)
	defer unlink()
	ref, err := a.eventRoster.Bind(call, credential)
	initial, ok := ref.Initial()
	if err != nil || !ok {
		if errors.Is(err, identity.ErrUnauthenticated) || err == nil {
			return nil, identity.ErrUnauthenticated
		}
		return nil, identity.ErrUnavailable
	}
	call, expires := context.WithDeadline(call, initial.ExpiresAt)
	defer expires()
	facts, err := a.eventRoster.AuthorizeEventRoster(call, initial.Actor, route, targets)
	if err != nil || len(facts) > len(targets) {
		if errors.Is(err, identity.ErrUnauthenticated) {
			return nil, err
		}
		return nil, identity.ErrUnavailable
	}
	if len(facts) == 0 {
		return []rosterstatus.Member{}, nil
	}
	observe, stop := context.WithTimeout(call, 850*time.Millisecond)
	bits, complete := a.connections.rosterConnections(observe, facts)
	stop()
	activityCall, stopActivity := context.WithTimeout(call, 250*time.Millisecond)
	recent, activityErr := a.eventRoster.EventActivity.Recent(activityCall, route, facts)
	stopActivity()
	confirmed, err := a.eventRoster.AuthorizeEventRoster(call, initial.Actor, route, targets)
	if err != nil || !slices.Equal(facts, confirmed) {
		if errors.Is(err, identity.ErrUnauthenticated) {
			return nil, err
		}
		return nil, identity.ErrUnavailable
	}
	still, err := ref.Revalidate(call)
	if err != nil || still.Actor != initial.Actor || owner.Err() != nil || call.Err() != nil || a.draining.Load() {
		return nil, identity.ErrUnavailable
	}
	now := time.Now()
	members := make([]rosterstatus.Member, 0, len(facts))
	for i, subject := range facts {
		if !subject.Version.ValidAt(route.Kind(), now) {
			return nil, identity.ErrUnauthenticated
		}
		result := rosterstatus.Member{Account: subject.Actor.Account, Connection: rosterstatus.Unknown, Activity: rosterstatus.Unknown}
		if complete {
			result.Connection = rosterstatus.NotObserved
			if bits&(1<<uint8(i)) != 0 {
				result.Connection = rosterstatus.Connected
			}
		}
		if activityErr == nil {
			result.Activity = rosterstatus.NotObserved
			if recent[result.Account] {
				result.Activity = rosterstatus.Recent
			}
		}
		members = append(members, result)
	}
	return members, nil
}
