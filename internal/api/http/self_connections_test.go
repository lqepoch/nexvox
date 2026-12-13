package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
)

func TestSelfConnectionsDoesNotAcceptAuthoritySelectorsOrAmbiguousRequests(t *testing.T) {
	ref := strings.Repeat("A", 43)
	pagePath := SelfConnectionsPath + "?pageSize=1&after=" + ref
	closePath := SelfConnectionsPath + "/" + ref + "/disconnect"
	var binds, reads, closes int
	h := NewSelfConnectionsHandler(func(_ context.Context, bearer string) (identity.SessionReference, error) {
		binds++
		if bearer != "owned-session" {
			t.Fatal("the endpoint did not pass the exact bearer")
		}
		return identity.SessionReference{}, nil
	}, func(_ context.Context, _ identity.SessionReference, n int, after string) (sessionregistry.InventoryPage, error) {
		reads++
		if n != 1 || after != ref {
			t.Fatal("the endpoint did not preserve the bounded inventory cursor")
		}
		return sessionregistry.InventoryPage{Connections: []sessionregistry.ConnectionView{
			{Reference: strings.Repeat("B", 42) + "A", ConnectedAt: time.Unix(1, 0).UTC()},
		}}, nil
	}, func(_ context.Context, _ identity.SessionReference, target string) error {
		closes++
		if target != ref {
			t.Fatal("the endpoint did not pass the exact opaque target")
		}
		return nil
	})
	for _, test := range []struct {
		method, path, body string
		edit               func(*http.Request)
		status             int
	}{
		{http.MethodGet, SelfConnectionsPath + "?tenant=foreign", "", nil, 400},
		{http.MethodGet, SelfConnectionsPath + "?pageSize=1&pageSize=2", "", nil, 400},
		{http.MethodGet, SelfConnectionsPath + "?after=" + ref + "&after=" + ref, "", nil, 400},
		{http.MethodGet, SelfConnectionsPath + "?pageSize=01", "", nil, 400},
		{http.MethodGet, SelfConnectionsPath + "?after=" + strings.Repeat("B", 43), "", nil, 400},
		{http.MethodGet, SelfConnectionsPath + "?pageSize=17", "", nil, 400},
		{http.MethodGet, SelfConnectionsPath + "?", "", nil, 400},
		{http.MethodPost, closePath + "?owner=foreign", "", nil, 400},
		{http.MethodPost, closePath, "{}", nil, 400},
		{http.MethodPost, closePath, "", func(r *http.Request) { r.Header.Set("Idempotency-Key", "unrecognized") }, 400},
		{http.MethodPost, SelfConnectionsPath + "/%41" + ref[1:] + "/disconnect", "", nil, 404},
		{http.MethodPost, SelfConnectionsPath + "/" + ref + "/disconnect/extra", "", nil, 404},
		{http.MethodGet, closePath, "", nil, 405},
		{http.MethodGet, pagePath, "", func(r *http.Request) { r.Header.Add("Authorization", "Bearer another") }, 401},
		{http.MethodGet, pagePath, "", nil, 200},
		{http.MethodPost, closePath, "", nil, 202},
	} {
		r := httptest.NewRequest(test.method, test.path, strings.NewReader(test.body))
		r.Header.Set("Authorization", "Bearer owned-session")
		if test.edit != nil {
			test.edit(r)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != test.status || w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatalf("%s %s got status %d and caching=%q, want %d and private, no-store", test.method, test.path, w.Code, w.Header().Get("Cache-Control"), test.status)
		}
		if test.status == 202 && w.Body.String() != "{\"accepted\":true}\n" {
			t.Fatal("target close response did not report acceptance only")
		}
	}
	if binds != 2 || reads != 1 || closes != 1 {
		t.Fatalf("invalid input entered authority or state: binds=%d reads=%d closes=%d", binds, reads, closes)
	}
}
