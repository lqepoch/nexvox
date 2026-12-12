package worldruntime

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/dispatch"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type admissionFunc func(context.Context, string) (httpapi.Actor, error)

func (f admissionFunc) Authenticate(ctx context.Context, raw string) (httpapi.Actor, error) {
	return f(ctx, raw)
}

type policyFunc func(context.Context, send.VerifiedActor, channel.WorldChannelKey) error

func (f policyFunc) AuthorizeSend(ctx context.Context, actor send.VerifiedActor, route channel.WorldChannelKey) error {
	return f(ctx, actor, route)
}

type appendFunc func(context.Context, channel.WorldChannelKey, string, string, message.Envelope) (send.CommitReceipt, error)

func (f appendFunc) Append(ctx context.Context, route channel.WorldChannelKey, actor, key string, env message.Envelope) (send.CommitReceipt, error) {
	return f(ctx, route, actor, key, env)
}

func TestWorldAssemblyRequiresOwnerDependencies(t *testing.T) {
	if h, err := NewIngress(nil, nil, nil, send.Config{}, time.Second, nil); h != nil || err == nil {
		t.Fatal("missing ingress authority did not fail closed")
	}
	if d, err := NewDispatch(nil, nil, dispatch.Config{}, nil); d != nil || err != dispatch.ErrConfig {
		t.Fatal("missing dispatch ownership did not fail closed")
	}
}

func TestWorldIngressSharedResponseContract(t *testing.T) {
	tenant, _ := channel.ParseTenantID("owned")
	id, _ := message.ParseID("accepted-id")
	cfg := send.Config{Timeout: time.Second, Now: time.Now, NewID: func(context.Context) (message.ID, error) { return id, nil }}
	auth := admissionFunc(func(context.Context, string) (httpapi.Actor, error) {
		return httpapi.Actor{Tenant: tenant, Subject: "owner"}, nil
	})
	for _, tc := range []struct {
		name   string
		deny   bool
		store  error
		status int
	}{
		{name: "accepted", status: http.StatusAccepted},
		{name: "policy denial", deny: true, status: http.StatusForbidden},
		{name: "conflict", store: send.ErrConflict, status: http.StatusConflict},
		{name: "rate limit", store: send.RateLimited{RetryAfter: time.Second}, status: http.StatusTooManyRequests},
		{name: "uncertain store", store: errors.New("owner-only backend detail"), status: http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := policyFunc(func(context.Context, send.VerifiedActor, channel.WorldChannelKey) error {
				if tc.deny {
					return send.ErrDenied
				}
				return nil
			})
			count := 0
			store := appendFunc(func(_ context.Context, route channel.WorldChannelKey, actor, key string, env message.Envelope) (send.CommitReceipt, error) {
				count++
				if route.Tenant() != tenant || actor != "owner" || key != "request-key" || env.Body() != "local message" {
					t.Fatal("wrong exact storage scope")
				}
				return send.CommitReceipt{Route: route, Envelope: env}, tc.store
			})
			h, err := NewIngress(auth, policy, store, cfg, 2*time.Second, nil)
			if err != nil {
				t.Fatal(err)
			}
			request := httptest.NewRequest(http.MethodPost, "/v1/tenants/owned/worlds/game/channels/one/messages", strings.NewReader(`{"body":"local message"}`))
			request.Header.Set("Authorization", "Bearer synthetic")
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Idempotency-Key", "request-key")
			response := httptest.NewRecorder()
			h.ServeHTTP(response, request)
			if response.Code != tc.status || strings.Contains(response.Body.String(), "owner-only backend detail") {
				t.Fatalf("unexpected public response status %d", response.Code)
			}
			if (count == 0) != tc.deny || count > 1 {
				t.Fatalf("unexpected storage invocation count %d", count)
			}
			if tc.status == http.StatusAccepted && !strings.Contains(response.Body.String(), `"milestones":["DELIVERY_MILESTONE_ACCEPTED"]`) {
				t.Fatal("acceptance advertised the wrong milestone")
			}
		})
	}
}
