package localchat

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/service/authorization"
	"github.com/lqepoch/nexvox/internal/service/history"
)

type historyCheck func(context.Context, history.Actor, channel.WorldChannelKey) error

func (f historyCheck) AuthorizeHistory(ctx context.Context, a history.Actor, r channel.WorldChannelKey) error {
	return f(ctx, a, r)
}

func TestWorldHistoryReauthorizesBeforeCursorUseWithoutDispatch(t *testing.T) {
	route := channelFor(t, "tenant-history")
	cfg := baseConfig(route.Tenant())
	actor := send.VerifiedActor{Tenant: route.Tenant(), Subject: "player"}
	cfg.Verify = func(_ context.Context, token string) (Identity, error) {
		if token != "synthetic-player" {
			return Identity{}, httpapi.ErrUnauthenticated
		}
		return Identity{Actor: actor, ExpiresAt: time.Now().Add(time.Hour)}, nil
	}
	cfg.Check = func(_ context.Context, a send.VerifiedActor, r channel.WorldChannelKey, action authorization.Action) error {
		if a != actor || r != route || action != authorization.Publish {
			return authorization.ErrDenied
		}
		return nil
	}
	var enabled atomic.Bool
	var checks atomic.Uint32
	enabled.Store(true)
	cfg.WorldHistory = &WorldHistoryConfig{Route: route, Authorize: historyCheck(func(_ context.Context, a history.Actor, r channel.WorldChannelKey) error {
		checks.Add(1)
		if a.Tenant != actor.Tenant || a.Subject != actor.Subject || r != route || !enabled.Load() {
			return history.ErrNotFound
		}
		return nil
	})}
	app, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close(t.Context())
	mux := http.NewServeMux()
	mux.Handle("POST "+httpapi.SendMessagePath, app.SendHandler())
	mux.Handle("GET "+httpapi.ListMessagesPath, app.WorldHistoryHandler())
	server := httptest.NewServer(mux)
	defer server.Close()
	client := server.Client()
	client.Timeout = time.Second
	for _, key := range []string{"first", "second"} {
		if status, _ := post(t, client, strings.TrimPrefix(server.URL, "http://"), route, "synthetic-player", key, key); status != http.StatusAccepted {
			t.Fatal("accepted fixture message missing", status)
		}
	}
	get := func(query string) (int, string) {
		t.Helper()
		path := "/v1/tenants/" + route.Tenant().String() + "/worlds/" + route.World().String() + "/channels/" + route.Channel().String() + "/messages?" + query
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer synthetic-player")
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var raw json.RawMessage
		if err := json.NewDecoder(res.Body).Decode(&raw); err != nil {
			t.Fatal(err)
		}
		return res.StatusCode, string(raw)
	}
	status, page := get("pageSize=1")
	var body struct {
		Token string `json:"nextPageToken"`
	}
	if status != http.StatusOK || json.Unmarshal([]byte(page), &body) != nil || body.Token == "" || !strings.Contains(page, "second") || checks.Load() != 1 {
		t.Fatal("accepted undispatched message missing from authorized local history")
	}
	enabled.Store(false)
	for _, token := range []string{body.Token, "forged"} {
		status, payload := get("pageSize=1&pageToken=" + url.QueryEscape(token))
		if status != http.StatusNotFound || strings.Contains(payload, "first") || strings.Contains(payload, "nextPageToken") {
			t.Fatal("revoked view released content or tested cursor authenticity")
		}
	}
	if checks.Load() != 3 {
		t.Fatal("current authority was not consulted for each page")
	}
}
