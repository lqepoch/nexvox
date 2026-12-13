package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/message"
)

func TestWorldReplyInputDoesNotChangePlainSend(t *testing.T) {
	for _, tc := range []struct {
		enabled bool
		body    string
		want    string
		valid   bool
	}{
		{false, `{"body":"x"}`, "", true},
		{true, `{"body":"x"}`, "", true},
		{true, `{"body":"x","replyTo":"original_1"}`, "original_1", true},
		{false, `{"body":"x","replyTo":"original_1"}`, "", false},
		{true, `{"body":"x","replyTo":null}`, "", false},
		{true, `{"body":"x","replyTo":"x","replyTo":"y"}`, "", false},
		{true, `{"body":"x","replyTo":"x/y"}`, "", false},
		{true, `{"body":"x","replyTo":"x","author":"x"}`, "", false},
	} {
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
		r.Header.Set("Content-Type", "application/json")
		body, target, err := readSendBody(httptest.NewRecorder(), r, tc.enabled)
		if (err == nil) != tc.valid || tc.valid && (body != "x" || target.String() != tc.want) {
			t.Fatalf("unexpected result for %s (enabled %t): %v", tc.body, tc.enabled, err)
		}
	}
}

func TestWorldReplyContextExposesOnlyAnAuthorizedOriginal(t *testing.T) {
	original, _ := message.ParseID("visible-original")
	at := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	calls := 0
	h, err := NewProtectedWorldReplyContextHandler(time.Second, func(_ context.Context, raw string, reply message.ID) (message.Envelope, error) {
		calls++
		if raw != "owned.credential" || reply.String() != "allowed-reply" {
			return message.Envelope{}, ErrNotFound
		}
		return message.NewEnvelope(original, "visible content", at)
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path, body, auth string
		want             int
		read             bool
	}{
		{ProtectedWorldReplyContextPath, `{"replyId":"allowed-reply"}`, "owned.credential", 200, true},
		{ProtectedWorldReplyContextPath, `{"replyId":"foreign"}`, "owned.credential", 404, true},
		{ProtectedWorldReplyContextPath, `{"replyId":"allowed-reply","actor":"caller"}`, "owned.credential", 400, false},
		{ProtectedWorldReplyContextPath + "?", `{"replyId":"allowed-reply"}`, "owned.credential", 400, false},
		{ProtectedWorldReplyContextPath, `{"replyId":"allowed-reply"}`, "", 401, false},
	} {
		before := calls
		req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
		req.Header.Set("Content-Type", "application/json")
		if tc.auth != "" {
			req.Header.Set("Authorization", "Bearer "+tc.auth)
		}
		out := httptest.NewRecorder()
		h.ServeHTTP(out, req)
		if out.Code != tc.want || (calls > before) != tc.read || out.Header().Get("Cache-Control") != "private, no-store" ||
			strings.Contains(out.Body.String(), "visible content") != (tc.want == 200) {
			t.Fatalf("invalid protected result for %+v: %d", tc, out.Code)
		}
	}
}
