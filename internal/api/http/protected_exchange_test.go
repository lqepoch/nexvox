package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type protectedExchangeFunc func(context.Context, string, message.ID) (identity.SessionBearer, time.Time, error)

func (f protectedExchangeFunc) Exchange(c context.Context, s string, id message.ID) (identity.SessionBearer, time.Time, error) {
	return f(c, s, id)
}

func TestProtectedExchangeStrictInputAndConcealment(t *testing.T) {
	calls := 0
	h, err := NewProtectedExchangeHandler(protectedExchangeFunc(func(ctx context.Context, token string, id message.ID) (identity.SessionBearer, time.Time, error) {
		calls++
		if !locationDeadline(ctx) || token != "test.signature" || id.String() != "character-1" {
			t.Fatal("rewritten or unbounded issuer input")
		}
		return identity.SessionBearer{}, time.Time{}, identity.ErrUnauthenticated
	}), time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	valid := `{"characterId":"character-1"}`
	for _, tc := range []struct {
		path, method, body, extra string
		want                      int
	}{
		{ProtectedExchangePath, http.MethodPost, `{"characterId":"character-1","account":"override"}`, "", 400},
		{ProtectedExchangePath, http.MethodPost, `{"characterId":"character-1","characterId":"character-1"}`, "", 400},
		{ProtectedExchangePath, http.MethodPost, valid + `{}`, "", 400},
		{ProtectedExchangePath, http.MethodPost, valid + strings.Repeat(" ", 512), "", 400},
		{ProtectedExchangePath, http.MethodPost, `{"characterId":null}`, "", 400},
		{ProtectedExchangePath, http.MethodPost, valid, "idempotency", 400},
		{ProtectedExchangePath, http.MethodPost, valid, "duplicate authorization", 401},
		{ProtectedExchangePath, http.MethodPost, valid, "oversized authorization", 401},
		{ProtectedExchangePath + "?", http.MethodPost, valid, "", 400},
		{ProtectedExchangePath + "/", http.MethodPost, valid, "", 404},
		{ProtectedExchangePath, http.MethodGet, valid, "", 405},
		{ProtectedExchangePath, http.MethodPost, valid, "", 401},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer test.signature")
		switch tc.extra {
		case "idempotency":
			req.Header.Set("Idempotency-Key", "never")
		case "duplicate authorization":
			req.Header.Add("Authorization", "Bearer test.signature")
		case "oversized authorization":
			req.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 8193))
		}
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		if res.Code != tc.want || res.Header().Get("Cache-Control") != "private, no-store" ||
			strings.Contains(res.Body.String(), "sessionToken") || strings.Contains(res.Body.String(), "test.signature") {
			t.Fatalf("status %d, want %d, or leakage", res.Code, tc.want)
		}
	}
	if calls != 1 {
		t.Fatal("invalid requests invoked issuance", calls)
	}
}
