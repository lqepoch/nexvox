package centrifuge

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/publication"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

// SendOwnedGroup publishes one ephemeral message after fresh independent authorization.
// Success is a confirmed broker operation, not durability, delivery, or physical-time revocation.
// SendOwnedGroup 在独立实时核验后发布单条临时消息。
// 成功仅表示中间件操作获确认，不代表持久化、投递或物理时刻撤权。
func (a *Adapter) SendOwnedGroup(ctx context.Context, credential string, route channel.RoutingKey, body string) (_ message.ID, rejected error) {
	if a != nil && a.ownedGroupLog != nil {
		defer func() {
			event := logging.Event{Module: logging.Message, Code: logging.WorkCompleted}
			switch {
			case errors.Is(rejected, send.ErrDenied):
				event.Code, event.Reason = logging.RequestRejected, logging.NotAllowed
			case rejected != nil:
				event.Code, event.Reason = logging.DependencyUnavailable, logging.DependencyFailed
			}
			a.ownedGroupLog.TryLog(event)
		}()
	}
	var zero message.ID
	if a == nil || ctx == nil || a.ownedGroupSend == nil || a.ownedGroup == nil ||
		credential == "" || len(body) > publication.MaxBytes {
		return zero, send.ErrDenied
	}
	topic, accepted := a.ownedGroup.wireFor(route)
	if !accepted {
		return zero, send.ErrDenied
	}

	owner, complete := a.ownedGroupSend.acquire()
	if owner == nil {
		return zero, send.ErrUnavailable
	}
	defer complete()
	if a.draining.Load() {
		return zero, send.ErrUnavailable
	}
	call, stop := context.WithTimeout(ctx, policyTimeout)
	defer stop()
	unlink := context.AfterFunc(owner, stop)
	defer unlink()
	ref, err := a.ownedGroupSend.Bind(call, credential)
	initial, ok := ref.Initial()
	if err != nil || !ok || initial.Actor.Tenant != route.Scope().Tenant() || initial.Actor.World != route.Scope().World() {
		return zero, send.ErrDenied
	}
	call, deadline := context.WithDeadline(call, initial.ExpiresAt)
	defer deadline()
	if call.Err() != nil || owner.Err() != nil || !time.Now().Before(initial.ExpiresAt) {
		return zero, send.ErrDenied
	}
	var eventVersion channel.GroupMembershipVersion
	if route.Kind() == channel.KindEvent {
		if a.ownedGroupSend.ObserveTimedEventSend == nil {
			return zero, send.ErrDenied
		}
		version, err := a.ownedGroupSend.ObserveTimedEventSend(call, initial.Actor, route)
		if errors.Is(err, identity.ErrUnauthenticated) || err == nil && !version.ValidAt(route.Kind(), time.Now()) {
			return zero, send.ErrDenied
		}
		if err != nil {
			return zero, send.ErrUnavailable
		}
		eventVersion = version
		var end context.CancelFunc
		call, end = context.WithDeadline(call, version.EventUntil)
		defer end()
	} else {
		if a.ownedGroupSend.AuthorizeOwnedGroupSend == nil {
			return zero, send.ErrDenied
		}
		if err := a.ownedGroupSend.AuthorizeOwnedGroupSend(call, initial.Actor, route); err != nil {
			if errors.Is(err, identity.ErrUnauthenticated) {
				return zero, send.ErrDenied
			}
			return zero, send.ErrUnavailable
		}
	}

	active, err := ref.Revalidate(call)
	now := time.Now()
	if err != nil || active.Actor != initial.Actor || call.Err() != nil || owner.Err() != nil ||
		!now.Before(active.ExpiresAt) || !now.Before(initial.ExpiresAt) || a.draining.Load() {
		return zero, send.ErrDenied
	}
	id, err := message.ParseID("g-" + rand.Text())
	if err != nil {
		return zero, send.ErrUnavailable
	}
	envelope, err := message.NewEnvelope(id, body, now)
	if err != nil {
		return zero, send.ErrDenied
	}
	payload, err := publication.EncodeGroupPlayerV2(route, active.Actor.Account.String(), envelope)
	if err != nil {
		return zero, send.ErrDenied
	}
	if call.Err() != nil || owner.Err() != nil || !time.Now().Before(active.ExpiresAt) {
		return zero, send.ErrUnavailable
	}
	if err := a.publishJSON(call, topic, nil, payload); err != nil || call.Err() != nil ||
		owner.Err() != nil || !time.Now().Before(active.ExpiresAt) {
		return zero, send.ErrUnavailable
	}
	if route.Kind() == channel.KindEvent && a.eventRoster != nil && a.eventRoster.EventActivity != nil {
		_ = a.eventRoster.EventActivity.Mark(call, route, identity.RosterStatusSubject{Actor: active.Actor, Version: eventVersion})
	}
	return id, nil
}
