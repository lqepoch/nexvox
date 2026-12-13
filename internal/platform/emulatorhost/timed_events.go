package emulatorhost

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
	"github.com/lqepoch/nexvox/internal/infrastructure/dynamo"
	"github.com/lqepoch/nexvox/internal/platform/protectedruntime"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

type timedEventsConfig struct {
	AppClient    string `json:"app_client_id"`
	Scope        string `json:"scope"`
	Writer       string `json:"writer_id"`
	Epoch        string `json:"writer_epoch"`
	MemberStatus bool   `json:"member_status_enabled"`
}

func (e timedEventsConfig) complete() bool {
	return e.AppClient != "" && e.Scope != "" && strings.Count(e.Scope, "/") == 1 &&
		!strings.ContainsAny(e.Scope, " \r\n\t") && !strings.HasPrefix(e.Scope, "/") && !strings.HasSuffix(e.Scope, "/") &&
		e.Writer != "" && e.Epoch != ""
}

func (c config) timedEvents(ctx context.Context, client *dynamodb.Client, issuer string,
	tenant channel.TenantID, world channel.WorldID, keys identity.LocalCognitoKeys, broker *valkey.ProtectedLoopback,
) (*protectedruntime.TimedEventsConfig, func(), error) {
	if c.Events == nil {
		return nil, func() {}, nil
	}
	e := c.Events
	writer, we := message.ParseID(e.Writer)
	epoch, ee := strconv.ParseUint(e.Epoch, 10, 64)
	scope, valid := channel.NewWorldScope(tenant, world)
	if !e.complete() || !valid || we != nil || ee != nil || epoch == 0 || strconv.FormatUint(epoch, 10) != e.Epoch {
		return nil, nil, errConfig
	}
	control, err := dynamo.NewTimedEventControl(client, c.AuthorityTable, scope, writer, epoch)
	if err != nil {
		return nil, nil, errConfig
	}
	observe, err := dynamo.NewProtectedGroupSubscription(c.AuthorityTable, client)
	if err != nil {
		return nil, nil, errConfig
	}
	discovery, err := dynamo.NewTimedEventDiscovery(client, c.AuthorityTable, scope)
	if err != nil {
		return nil, nil, errConfig
	}

	var activity *valkey.EventActivity
	if e.MemberStatus {
		activity, err = broker.NewEventActivity(ctx, scope)
		if err != nil {
			return nil, nil, errRuntime
		}
	}

	auth, err := identity.StartCognitoWorkloadLocal(ctx, identity.CognitoWorkloadConfig{
		Cognito:        cognito.Config{Issuer: issuer, ClientID: e.AppClient, RequiredScopes: []string{e.Scope}, MaxKeyAge: 2 * time.Minute},
		PlayerClientID: c.ClientID, Service: writer, Scope: scope, RefreshEvery: 30 * time.Second,
		RefreshTimeout: 2 * time.Second, VerifyTimeout: time.Second,
	}, keys)
	if err != nil {
		activity.Close()
		return nil, nil, errRuntime
	}
	release := func() {
		activity.Close()
		drain, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = auth.Close(drain)
	}
	mounted := &protectedruntime.TimedEventsConfig{
		Scope: scope, Auth: auth, Lease: 650 * time.Millisecond, Timeout: 2 * time.Second, Observe: observe.Observe, ObserveSend: observe.ObserveSend,
		Operations: httpapi.TimedEventControlOperations{
			Create: func(call context.Context, proof identity.WorkloadEvidence, input httpapi.TimedEventControlInput) (httpapi.TimedEventControlView, error) {
				return eventControlView(control.Create(call, proof, dynamo.TimedEventCreate(input)))
			},
			Get: func(call context.Context, proof identity.WorkloadEvidence, route channel.RoutingKey) (httpapi.TimedEventControlView, error) {
				return eventControlView(control.Get(call, proof, route))
			},
			Roster: func(call context.Context, proof identity.WorkloadEvidence, route channel.RoutingKey, input httpapi.TimedEventRosterInput) (uint64, error) {
				revision, err := control.ApplyRoster(call, proof, route, dynamo.TimedEventRosterChange(input))
				return revision, eventError(err)
			},

			Archive: func(call context.Context, proof identity.WorkloadEvidence, route channel.RoutingKey, revision uint64) (httpapi.TimedEventControlView, error) {
				return eventControlView(control.Archive(call, proof, route, revision))
			},
		},
		Player: httpapi.TimedEventPlayerOperations{
			List: func(call context.Context, ref identity.SessionReference) ([]httpapi.TimedEventPlayerView, bool, error) {
				result, err := discovery.List(call, ref)
				if err != nil {
					return nil, false, eventError(err)
				}
				events := make([]httpapi.TimedEventPlayerView, 0, len(result.Events))
				for _, row := range result.Events {
					view, err := eventPlayerView(row, nil)
					if err != nil {
						return nil, false, err
					}
					events = append(events, view)
				}
				return events, result.Partial, nil
			},
			Get: func(call context.Context, ref identity.SessionReference, route channel.RoutingKey) (httpapi.TimedEventPlayerView, error) {
				return eventPlayerView(discovery.Get(call, ref, route))
			},
		},
	}
	if activity != nil {
		mounted.StatusRoster, mounted.Activity = observe.StatusRoster, activity
	}
	return mounted, release, nil
}

func eventControlView(view dynamo.TimedEventView, err error) (httpapi.TimedEventControlView, error) {
	return httpapi.TimedEventControlView(view), eventError(err)
}

func eventPlayerView(view dynamo.TimedEventView, err error) (httpapi.TimedEventPlayerView, error) {
	if err != nil {
		return httpapi.TimedEventPlayerView{}, eventError(err)
	}
	topic, err := centrifuge.TimedEventTopic(view.Definition.Key())
	if err != nil {
		return httpapi.TimedEventPlayerView{}, httpapi.ErrUnavailable
	}
	return httpapi.TimedEventPlayerView{Definition: view.Definition, Label: view.Label, Topic: topic}, nil
}

func eventError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, identity.ErrInvalidConfig):
		return httpapi.ErrInvalidRequest
	case errors.Is(err, identity.ErrUnauthenticated):
		return httpapi.ErrNotFound
	case errors.Is(err, dynamo.ErrTimedEventConflict):
		return httpapi.ErrConflict
	default:
		return httpapi.ErrUnavailable
	}
}
