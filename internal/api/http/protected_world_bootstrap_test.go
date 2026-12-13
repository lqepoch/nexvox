package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestOwnedWorldBootstrapHasAnExactPrivateRequestShape(t *testing.T) {
	calls := 0
	h, err := NewProtectedWorldBootstrapHandler(time.Second, func(_ context.Context, token string) (ProtectedWorldBootstrap, error) {
		calls++
		if token != "test-session" {
			t.Fatal("unexpected token")
		}
		return ProtectedWorldBootstrap{Channel: "protected", Epoch: "current", Ticket: "short-scope"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, method, path, body string
		edit                     func(*http.Request)
		want                     int
	}{
		{"wrong path", "POST", "/wrong", "", nil, 404},
		{"escaped alias", "POST", "/v1/chat/world/recovery/%62ootstrap", "", nil, 404},
		{"wrong method", "GET", ProtectedWorldBootstrapPath, "", nil, 405},
		{"query", "POST", ProtectedWorldBootstrapPath + "?tenant=other", "", nil, 400},
		{"bare query", "POST", ProtectedWorldBootstrapPath + "?", "", nil, 400},
		{"body", "POST", ProtectedWorldBootstrapPath, "{}", nil, 400},
		{"chunked", "POST", ProtectedWorldBootstrapPath, "", func(r *http.Request) { r.TransferEncoding = []string{"chunked"} }, 400},
		{"idempotency", "POST", ProtectedWorldBootstrapPath, "", func(r *http.Request) { r.Header.Set("Idempotency-Key", "another") }, 400},
		{"ambiguous auth", "POST", ProtectedWorldBootstrapPath, "", func(r *http.Request) { r.Header.Add("Authorization", "Bearer another") }, 401},
		{"missing auth", "POST", ProtectedWorldBootstrapPath, "", func(r *http.Request) { r.Header.Del("Authorization") }, 401},
		{"exact", "POST", ProtectedWorldBootstrapPath, "", nil, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			r.Header.Set("Authorization", "Bearer test-session")
			if tc.edit != nil {
				tc.edit(r)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.want || w.Header().Get("Cache-Control") != "private, no-store" {
				t.Fatalf("got HTTP %d with cache policy %q, want %d and private/no-store", w.Code, w.Header().Get("Cache-Control"), tc.want)
			}
			if tc.want == 200 && !strings.Contains(w.Body.String(), `"messages":[]`) {
				t.Fatal("empty snapshot was not encoded as a list")
			}
			if tc.want != 200 && (strings.Contains(w.Body.String(), "short-scope") || calls != 0) {
				t.Fatal("invalid request entered the issuer or disclosed a ticket")
			}
		})
	}
	if calls != 1 {
		t.Fatalf("want one valid issue call, got %d", calls)
	}
}
