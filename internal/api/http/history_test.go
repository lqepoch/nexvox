package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/message"
)

type historyFunc func(context.Context, HistoryQuery) (HistoryPage, error)

func (f historyFunc) ListMessages(ctx context.Context, q HistoryQuery) (HistoryPage, error) {
	return f(ctx, q)
}

func historyConfig() HistoryConfig {
	return HistoryConfig{DefaultPageSize: 20, MaxPageSize: 100, Timeout: time.Second}
}

func historyFixture(t *testing.T, body string, at time.Time) message.Envelope {
	t.Helper()
	id, err := message.ParseID("stable-message-id")
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := message.NewEnvelope(id, body, at)
	if err != nil {
		t.Fatal(err)
	}
	return envelope
}

func testHistorian(t *testing.T, auth Authenticator, history Historian) http.Handler {
	t.Helper()
	h, err := NewHistoryHandler(auth, history, historyConfig())
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestHistoryLoopbackAndReauthorization(t *testing.T) {
	a := actor(t)
	at := time.Date(2026, 12, 12, 0, 0, 0, 7, time.UTC)
	envelope := historyFixture(t, "synthetic body", at)
	var authentications, requests atomic.Int32
	h := testHistorian(t, authFunc(func(ctx context.Context, token string) (Actor, error) {
		authentications.Add(1)
		if _, ok := ctx.Deadline(); !ok || token != "synthetic.access.token" {
			t.Error("history auth context or synthetic credential mismatch")
		}
		return a, nil
	}), historyFunc(func(ctx context.Context, q HistoryQuery) (HistoryPage, error) {
		if _, ok := ctx.Deadline(); !ok || q.Actor != a ||
			q.Channel.Tenant().String() != "tenant-a" ||
			q.Channel.World().String() != "world-a" || q.Channel.Channel().String() != "general" {
			t.Errorf("untrusted or misrouted query: %+v", q)
		}
		switch requests.Add(1) {
		case 1:
			if q.PageSize != 20 || q.PageToken != "" {
				t.Errorf("default page query = %+v", q)
			}
			return HistoryPage{Messages: []message.Envelope{envelope}, NextPageToken: "opaque.page_2"}, nil
		case 2:
			if q.PageSize != 20 || q.PageToken != "opaque.page_2" {
				t.Errorf("rewritten second page query: %+v", q)
			}
			return HistoryPage{}, nil
		default:
			// Simulate an authority revocation before the caller reuses its cursor.
			// 模拟调用者再次使用游标前，访问权限已被撤销。
			return HistoryPage{}, ErrNotFound
		}
	}))
	mux := http.NewServeMux()
	mux.Handle("GET "+ListMessagesPath, h)
	server := httptest.NewServer(mux)
	defer server.Close()

	request := func(query string, wantCode int, target any) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+fixturePath+query, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer synthetic.access.token")
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != wantCode || resp.Header.Get("Cache-Control") != "private, no-store" {
			t.Fatalf("got %d or unexpected caching headers; want %d with no-store", resp.StatusCode, wantCode)
		}
		if err := json.NewDecoder(resp.Body).Decode(target); err != nil {
			t.Fatal(err)
		}
	}

	var first listResponse
	request("?pageSize=0", 200, &first)
	if len(first.Messages) != 1 || first.Messages[0] != (historyMessage{"stable-message-id", "synthetic body", at}) ||
		first.NextPageToken != "opaque.page_2" {
		t.Fatalf("first page = %+v", first)
	}
	var empty listResponse
	request("?pageSize=20&pageToken=opaque.page_2", 200, &empty)
	if empty.Messages == nil || len(empty.Messages) != 0 || empty.NextPageToken != "" {
		t.Fatalf("empty history must return a JSON array: %+v", empty)
	}
	var hidden publicError
	request("?pageSize=20&pageToken=opaque.page_2", 404, &hidden)
	if hidden != (publicError{"not_found", "no_retry"}) || authentications.Load() != 3 || requests.Load() != 3 {
		t.Fatal("cursor replay bypassed fresh history authorization")
	}
}

func TestHistoryInvalidInputsNeverReachStore(t *testing.T) {
	a := actor(t)
	for _, tc := range []struct {
		name, method, target string
		authHeader           string
		status               int
	}{
		{"wrong method", "POST", fixturePath, "Bearer valid", 405},
		{"missing credentials", "GET", fixturePath, "", 401},
		{"malformed credentials", "GET", fixturePath, "Basic invalid", 401},
		{"encoded route alias", "GET", strings.Replace(fixturePath, "tenant-a", "tenant%2da", 1), "Bearer valid", 404},
		{"cross tenant checked before cursor", "GET", strings.Replace(fixturePath, "tenant-a", "other", 1) + "?pageToken=bad+token", "Bearer valid", 404},
		{"oversize raw query", "GET", fixturePath + "?pageToken=" + strings.Repeat("x", maxHistoryQuerySize), "Bearer valid", 400},
		{"unknown query", "GET", fixturePath + "?tenantId=other", "Bearer valid", 400},
		{"repeated size", "GET", fixturePath + "?pageSize=3&pageSize=3", "Bearer valid", 400},
		{"repeated cursor", "GET", fixturePath + "?pageToken=x&pageToken=y", "Bearer valid", 400},
		{"negative size", "GET", fixturePath + "?pageSize=-1", "Bearer valid", 400},
		{"empty size", "GET", fixturePath + "?pageSize=", "Bearer valid", 400},
		{"over configured bound", "GET", fixturePath + "?pageSize=101", "Bearer valid", 400},
		{"beyond uint32", "GET", fixturePath + "?pageSize=4294967296", "Bearer valid", 400},
		{"invalid escape", "GET", fixturePath + "?pageToken=%ZZ", "Bearer valid", 400},
		{"invalid cursor characters", "GET", fixturePath + "?pageToken=a%2Fb", "Bearer valid", 400},
		{"oversize cursor", "GET", fixturePath + "?pageToken=" + strings.Repeat("x", maxCursorBytes+1), "Bearer valid", 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := testHistorian(t, authFunc(func(context.Context, string) (Actor, error) { return a, nil }),
				historyFunc(func(context.Context, HistoryQuery) (HistoryPage, error) {
					t.Fatal("invalid request reached history")
					return HistoryPage{}, nil
				}))
			req := httptest.NewRequest(tc.method, tc.target, nil)
			if tc.authHeader != "" {
				req.Header.Set("Authorization", tc.authHeader)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != tc.status || w.Header().Get("Cache-Control") != "private, no-store" ||
				(w.Header().Get("WWW-Authenticate") == "Bearer") != (tc.status == 401) {
				t.Fatalf("got status %d header %v; want %d", w.Code, w.Header(), tc.status)
			}
		})
	}
}

func TestHistoryMasksExistenceAndAuthorityErrors(t *testing.T) {
	a := actor(t)
	const diagnostic = "internal route diagnostic"
	for _, tc := range []struct {
		name          string
		path          string
		a             Actor
		authErr       error
		historyErr    error
		want          int
		wantHistory   bool
		wantOpaque404 bool
	}{
		{"cross tenant", strings.Replace(fixturePath, "tenant-a", "other", 1), a, nil, nil, 404, false, true},
		{"absent", fixturePath, a, nil, ErrNotFound, 404, true, true},
		{"concealed", fixturePath, a, nil, fmt.Errorf("%s: %w", diagnostic, ErrNotFound), 404, true, true},
		{"invalid authenticated binding", fixturePath, Actor{}, nil, nil, 401, false, false},
		{"invalid credential", fixturePath, a, ErrUnauthenticated, nil, 401, false, false},
		{"authority outage", fixturePath, a, errors.New(diagnostic), nil, 503, false, false},
		{"history policy unavailable", fixturePath, a, nil, ErrUnavailable, 503, true, false},
		{"history unexpected error", fixturePath, a, nil, errors.New(diagnostic), 500, true, false},
		{"unbound cursor", fixturePath + "?pageToken=valid-looking", a, nil, ErrInvalidRequest, 400, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			called := false
			h := testHistorian(t,
				authFunc(func(context.Context, string) (Actor, error) { return tc.a, tc.authErr }),
				historyFunc(func(context.Context, HistoryQuery) (HistoryPage, error) {
					called = true
					return HistoryPage{}, tc.historyErr
				}))
			req := makeRequest(http.MethodGet, tc.path, "")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if called != tc.wantHistory || w.Code != tc.want || strings.Contains(w.Body.String(), diagnostic) {
				t.Fatalf("history lookup=%t, status=%d, body=%s", called, w.Code, w.Body.String())
			}
			const notFound = "{\"reason\":\"not_found\",\"retry\":\"no_retry\"}\n"
			if tc.wantOpaque404 && w.Body.String() != notFound {
				t.Fatal("absent/concealed response diverged from canonical bytes")
			}
		})
	}
}

func TestHistoryRejectsBadResultPages(t *testing.T) {
	a := actor(t)
	at := time.Unix(123, 0)
	ok := historyFixture(t, "body", at)
	for _, tc := range []struct {
		name string
		page HistoryPage
	}{
		{"too many messages", HistoryPage{Messages: []message.Envelope{ok, ok}}},
		{"bad next token", HistoryPage{NextPageToken: "/bad"}},
		{"unchanged next token", HistoryPage{NextPageToken: "prior"}},
		{"missing envelope", HistoryPage{Messages: []message.Envelope{{}}}},
		{"oversized body", HistoryPage{Messages: []message.Envelope{historyFixture(t, strings.Repeat("x", MaxSendRequestBytes+1), at)}}},
		{"non UTF8", HistoryPage{Messages: []message.Envelope{historyFixture(t, "\xff", at)}}},
		{"invalid history timestamp", HistoryPage{Messages: []message.Envelope{historyFixture(t, "body", time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC))}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := testHistorian(t, authFunc(func(context.Context, string) (Actor, error) { return a, nil }),
				historyFunc(func(_ context.Context, q HistoryQuery) (HistoryPage, error) {
					if q.PageSize != 1 || q.PageToken != "prior" {
						t.Errorf("got unexpected history query %+v", q)
					}
					return tc.page, nil
				}))
			w := httptest.NewRecorder()
			h.ServeHTTP(w, makeRequest(http.MethodGet, fixturePath+"?pageSize=1&pageToken=prior", ""))
			if w.Code != 500 || strings.Contains(w.Body.String(), "nextPageToken") {
				t.Fatalf("invalid backend page exposed: %d %s", w.Code, w.Body)
			}
		})
	}
}

func TestHistoryCancellation(t *testing.T) {
	a := actor(t)
	for _, tc := range []struct {
		name   string
		cancel bool
		stage  string
	}{
		{"pre-canceled", true, "none"},
		{"auth timeout", false, "auth"},
		{"history timeout", false, "history"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := historyConfig()
			config.Timeout = 10 * time.Millisecond
			h, err := NewHistoryHandler(authFunc(func(ctx context.Context, _ string) (Actor, error) {
				if tc.stage == "none" {
					t.Fatal("canceled request reached authenticator")
				}
				if tc.stage == "auth" {
					<-ctx.Done()
				}
				return a, nil
			}), historyFunc(func(ctx context.Context, _ HistoryQuery) (HistoryPage, error) {
				if tc.stage != "history" {
					t.Fatal("unauthorized request reached history")
				}
				<-ctx.Done()
				return HistoryPage{NextPageToken: "too-late"}, nil
			}), config)
			if err != nil {
				t.Fatal(err)
			}
			req := makeRequest(http.MethodGet, fixturePath, "")
			if tc.cancel {
				ctx, cancel := context.WithCancel(req.Context())
				cancel()
				req = req.WithContext(ctx)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != 503 || strings.Contains(w.Body.String(), "too-late") {
				t.Fatalf("late history result returned %d: %s", w.Code, w.Body)
			}
		})
	}
	if h, err := NewHistoryHandler(nil, nil, HistoryConfig{}); h != nil || !errors.Is(err, ErrUnavailable) {
		t.Fatal("misconfigured history handler was constructed")
	}
}
