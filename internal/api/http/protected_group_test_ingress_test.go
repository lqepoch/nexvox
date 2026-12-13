package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func TestOwnedGroupEphemeralIngressHasNoReplayOrRouteOverride(t *testing.T) {
	group, _ := channel.ParseWorldRoutingKey(channel.KindGuild, "owned-t", "owned-w", "guild")
	out, _ := message.ParseID("owned-message")
	for _, tc := range []struct {
		name, path, method, token, retry, body, result string
		err                                            error
		status, calls                                  int
	}{
		{"success", GroupTestSendPath, http.MethodPost, "owned", "", `{"body":"text"}`, `"delivery":"ephemeral"`, nil, 200, 1},
		{"broker unconfirmed", GroupTestSendPath, http.MethodPost, "owned", "", `{"body":"text"}`, `"no_retry"`, send.ErrUnavailable, 503, 1},
		{"denied", GroupTestSendPath, http.MethodPost, "owned", "", `{"body":"text"}`, "", send.ErrDenied, 404, 1},
		{"not POST", GroupTestSendPath, http.MethodGet, "owned", "", `{}`, "", nil, 405, 0},
		{"no bearer", GroupTestSendPath, http.MethodPost, "", "", `{"body":"text"}`, "", nil, 401, 0},
		{"client sender", GroupTestSendPath, http.MethodPost, "owned", "", `{"body":"text","sender":"untrusted"}`, "", nil, 400, 0},
		{"client route", GroupTestSendPath, http.MethodPost, "owned", "", `{"body":"text","channel":"elsewhere"}`, "", nil, 400, 0},
		{"duplicate body", GroupTestSendPath, http.MethodPost, "owned", "", `{"body":"text","body":"other"}`, "", nil, 400, 0},
		{"query", GroupTestSendPath + "?group=elsewhere", http.MethodPost, "owned", "", `{"body":"text"}`, "", nil, 400, 0},
		{"encoded path", "/internal/test/group/%73end", http.MethodPost, "owned", "", `{"body":"text"}`, "", nil, 404, 0},
		{"no idempotency", GroupTestSendPath, http.MethodPost, "owned", "could-be-retry", `{"body":"text"}`, "", nil, 400, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			h, err := NewProtectedGroupTestHandler(group, time.Second, func(_ context.Context, token string, target channel.RoutingKey, body string) (message.ID, error) {
				calls++
				if token != "owned" || target != group || body != "text" {
					t.Fatal("unexpected untrusted input reached the exact owned publisher")
				}
				return out, tc.err
			})
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			if tc.retry != "" {
				req.Header.Set("Idempotency-Key", tc.retry)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.status || calls != tc.calls || rec.Header().Get("Cache-Control") != "private, no-store" ||
				tc.result != "" && !strings.Contains(rec.Body.String(), tc.result) {
				t.Fatalf("unexpected group route result: HTTP %d and %d publish calls", rec.Code, calls)
			}
		})
	}
}
