package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type tradePublishFunc func(context.Context, Actor, channel.RoutingKey, string) (message.ID, time.Duration, error)

func (f tradePublishFunc) BroadcastTrade(ctx context.Context, actor Actor, key channel.RoutingKey, body string) (message.ID, time.Duration, error) {
	return f(ctx, actor, key, body)
}

func TestTradeHTTPDoesNotOfferRetryAfterAttempt(t *testing.T) {
	const path = "/v1/tenants/tenant-a/worlds/world-a/trade-channels/general/broadcasts"
	verified := actor(t)
	var calls int
	h := &tradeHandler{
		player:  authFunc(func(context.Context, string) (Actor, error) { return verified, nil }),
		timeout: time.Second,
		dispatch: tradePublishFunc(func(_ context.Context, got Actor, key channel.RoutingKey, body string) (message.ID, time.Duration, error) {
			calls++
			if got != verified || key.Kind() != channel.KindTrade || key.Scope().Tenant() != verified.Tenant || body != "test body" {
				t.Fatal("transport altered verified actor, route or body")
			}
			return message.ID{}, 0, ErrPublicationUnconfirmed
		}),
	}
	req := makeRequest(http.MethodPost, path, `{"body":"test body"}`)
	req.Header.Del("Idempotency-Key")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	var reply publicError
	if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil ||
		w.Code != http.StatusServiceUnavailable || reply.Reason != "publication_unconfirmed" ||
		reply.Retry != "no_retry" || w.Header().Get("Retry-After") != "" || calls != 1 {
		t.Fatalf("unexpected ambiguous publication result: %d %+v; calls=%d", w.Code, reply, calls)
	}
}

func TestTradeAndSystemRouteIdentityAndBoundary(t *testing.T) {
	const prefix = "/v1/tenants/Tenant-A/worlds/World-A/"
	for _, endpoint := range []struct {
		segment, action string
		kind            channel.ChannelKind
		parse           func(*http.Request) (channel.RoutingKey, error)
	}{
		{"trade-channels", "broadcasts", channel.KindTrade, func(r *http.Request) (channel.RoutingKey, error) {
			key, _, err := parseTradeRoute(r)
			return key, err
		}},
		{"system-channels", "announcements", channel.KindSystem, parseSystemRoute},
	} {
		want := prefix + endpoint.segment + "/General/" + endpoint.action
		key, err := endpoint.parse(httptest.NewRequest(http.MethodPost, want, nil))
		if err != nil || key.Kind() != endpoint.kind || key.ID().String() != "General" ||
			key.Scope().Tenant().String() != "Tenant-A" || key.Scope().World().String() != "World-A" {
			t.Fatalf("%s did not preserve exact typed identity: %v", endpoint.segment, err)
		}
		for _, bad := range []struct {
			path string
			err  error
		}{
			{want + "/extra", ErrNotFound},
			{want + "?", ErrInvalidRequest},
			{want + "?other=1", ErrInvalidRequest},
			{prefix + endpoint.segment + "/%47eneral/" + endpoint.action, ErrNotFound},
			{prefix + endpoint.segment + "/general:extra/" + endpoint.action, ErrInvalidRequest},
		} {
			got, err := endpoint.parse(httptest.NewRequest(http.MethodPost, bad.path, nil))
			if got.Valid() || err != bad.err {
				t.Fatalf("%q: got %v, want %v", bad.path, err, bad.err)
			}
		}
	}
}
