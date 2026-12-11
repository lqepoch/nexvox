package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const fixturePath = "/v1/tenants/tenant-a/worlds/world-a/channels/general/messages"

type authFunc func(context.Context, string) (Actor, error)
type sendFunc func(context.Context, SendCommand) (SendReceipt, error)

func (f authFunc) Authenticate(ctx context.Context, raw string) (Actor, error) { return f(ctx, raw) }
func (f sendFunc) SendMessage(ctx context.Context, cmd SendCommand) (SendReceipt, error) {
	return f(ctx, cmd)
}

func actor(t *testing.T) Actor {
	t.Helper()
	tenant, err := channel.ParseTenantID("tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	return Actor{Tenant: tenant, Subject: "verified-player"}
}

func receipt(t *testing.T, durable bool) SendReceipt {
	t.Helper()
	id, err := message.ParseID("msg-1")
	if err != nil {
		t.Fatal(err)
	}
	progress := message.StartDelivery(durable)
	if durable {
		progress, err = progress.Record(message.Persisted)
		if err != nil {
			t.Fatal(err)
		}
	}
	return SendReceipt{ID: id, Delivery: progress}
}

func makeRequest(method, url, body string) *http.Request {
	req := httptest.NewRequest(method, url, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer synthetic.access.token")
	req.Header.Set("Idempotency-Key", "fixture-01")
	return req
}

func run(t *testing.T, a Authenticator, s Sender, req *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	h, err := NewSendHandler(a, s, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func TestLoopbackSend(t *testing.T) {
	verified := actor(t)
	accepted := receipt(t, true)
	h, err := NewSendHandler(authFunc(func(ctx context.Context, token string) (Actor, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("auth hook received no request budget")
		}
		if token != "synthetic.access.token" {
			t.Errorf("auth hook received %q", token)
		}
		return verified, nil
	}), sendFunc(func(ctx context.Context, cmd SendCommand) (SendReceipt, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("send use case received no request budget")
		}
		// Actor identity is from verified context; route fields are only requested selectors.
		// 主体身份来自已验证上下文，路径字段只是请求指定的目标。
		if cmd.Actor != verified || cmd.Channel.Tenant().String() != "tenant-a" ||
			cmd.Channel.World().String() != "world-a" || cmd.Channel.Channel().String() != "general" ||
			cmd.Body != "  世界\n" || cmd.IdempotencyKey != "fixture-01" {
			t.Errorf("unexpected command: %+v", cmd)
		}
		return accepted, nil
	}), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("POST "+SendMessagePath, h)
	server := httptest.NewServer(mux)
	defer server.Close()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+fixturePath, strings.NewReader(`{"body":"  世界\n"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header = makeRequest(http.MethodPost, fixturePath, "").Header.Clone()
	req.Header.Set("Authorization", "bEaReR synthetic.access.token")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var got sendResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusAccepted || resp.Header.Get("Cache-Control") != "private, no-store" ||
		resp.Header.Get("Content-Type") != "application/json" || got.MessageID != "msg-1" ||
		strings.Join(got.Milestones, ",") != "DELIVERY_MILESTONE_ACCEPTED,DELIVERY_MILESTONE_PERSISTED" {
		t.Fatalf("unexpected HTTP result: %d, %+v", resp.StatusCode, got)
	}
}

func TestInvalidInputsNeverReachSender(t *testing.T) {
	verified := actor(t)
	for _, tc := range []struct {
		name, method, path, body string
		change                   func(*http.Request)
		status                   int
		authCalled               bool
	}{
		{"wrong method", "GET", fixturePath, "", nil, 405, false},
		{"no credential", "POST", fixturePath, `{"body":"ok"}`, func(r *http.Request) { r.Header.Del("Authorization") }, 401, false},
		{"duplicate credential", "POST", fixturePath, `{"body":"ok"}`, func(r *http.Request) { r.Header.Add("Authorization", "Bearer extra") }, 401, false},
		{"wrong scheme", "POST", fixturePath, `{"body":"ok"}`, func(r *http.Request) { r.Header.Set("Authorization", "Basic hidden") }, 401, false},
		{"joined credential", "POST", fixturePath, `{"body":"ok"}`, func(r *http.Request) { r.Header.Set("Authorization", "Bearer a,Bearer b") }, 401, false},
		{"credential too large", "POST", fixturePath, `{"body":"ok"}`, func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+strings.Repeat("a", maxTokenBytes+1)) }, 401, false},
		{"padding only", "POST", fixturePath, `{"body":"ok"}`, func(r *http.Request) { r.Header.Set("Authorization", "Bearer ===") }, 401, false},
		{"noncanonical escape", "POST", "/v1/tenants/tenant%2Da/worlds/world-a/channels/general/messages", `{"body":"ok"}`, nil, 404, true},
		{"cross tenant", "POST", strings.Replace(fixturePath, "tenant-a", "tenant-b", 1), `{"body":"ok"}`, nil, 404, true},
		{"noncanonical trailing slash", "POST", fixturePath + "/", `{"body":"ok"}`, nil, 404, true},
		{"invalid typed ID", "POST", strings.Replace(fixturePath, "world-a", "world.a", 1), `{"body":"ok"}`, nil, 400, true},
		{"query prohibited", "POST", fixturePath + "?actorId=other", `{"body":"ok"}`, nil, 400, true},
		{"missing key", "POST", fixturePath, `{"body":"ok"}`, func(r *http.Request) { r.Header.Del("Idempotency-Key") }, 400, true},
		{"duplicate key", "POST", fixturePath, `{"body":"ok"}`, func(r *http.Request) { r.Header.Add("Idempotency-Key", "another") }, 400, true},
		{"non-ID key alphabet", "POST", fixturePath, `{"body":"ok"}`, func(r *http.Request) { r.Header.Set("Idempotency-Key", "a.b") }, 400, true},
		{"ambiguous folded key", "POST", fixturePath, `{"body":"ok"}`, func(r *http.Request) { r.Header.Set("Idempotency-Key", "a,b") }, 400, true},
		{"long key", "POST", fixturePath, `{"body":"ok"}`, func(r *http.Request) { r.Header.Set("Idempotency-Key", strings.Repeat("x", message.MaxIDBytes+1)) }, 400, true},
		{"non JSON", "POST", fixturePath, `{"body":"ok"}`, func(r *http.Request) { r.Header.Set("Content-Type", "text/plain") }, 400, true},
		{"content type ambiguity", "POST", fixturePath, `{"body":"ok"}`, func(r *http.Request) { r.Header.Add("Content-Type", "text/plain") }, 400, true},
		{"content encoding unsupported", "POST", fixturePath, `{"body":"ok"}`, func(r *http.Request) { r.Header.Set("Content-Encoding", "gzip") }, 400, true},
		{"missing body", "POST", fixturePath, `{}`, nil, 400, true},
		{"null body", "POST", fixturePath, `{"body":null}`, nil, 400, true},
		{"trailing JSON", "POST", fixturePath, `{"body":"ok"} {}`, nil, 400, true},
		{"unknown field", "POST", fixturePath, `{"body":"ok","actor":"other"}`, nil, 400, true},
		{"case mismatch", "POST", fixturePath, `{"Body":"ok"}`, nil, 400, true},
		{"duplicate member", "POST", fixturePath, `{"body":"ok","body":"other"}`, nil, 400, true},
		{"invalid UTF-8", "POST", fixturePath, "{\"body\":\"\xff\"}", nil, 400, true},
		{"wire body exceeds budget", "POST", fixturePath, `{"body":"` + strings.Repeat("a", MaxEncodedBodyBytes-1) + `"}`, nil, 400, true},
		{"wire escapes exceed budget", "POST", fixturePath, `{"body":"` + strings.Repeat("<", (MaxEncodedBodyBytes-2)/6+1) + `"}`, nil, 400, true},
		{"known oversize request", "POST", fixturePath, `{"body":"ok"}` + strings.Repeat(" ", MaxSendRequestBytes), nil, 400, true},
		{"streamed oversize request", "POST", fixturePath, `{"body":"ok"}` + strings.Repeat(" ", MaxSendRequestBytes), func(r *http.Request) { r.ContentLength = -1 }, 400, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := makeRequest(tc.method, tc.path, tc.body)
			if tc.change != nil {
				tc.change(req)
			}
			authCalled := false
			w := run(t, authFunc(func(context.Context, string) (Actor, error) {
				authCalled = true
				return verified, nil
			}), sendFunc(func(context.Context, SendCommand) (SendReceipt, error) {
				t.Fatal("invalid request reached sender")
				return SendReceipt{}, nil
			}), req)
			if w.Code != tc.status || authCalled != tc.authCalled {
				t.Fatalf("got status %d and authCalled=%t; want %d and %t", w.Code, authCalled, tc.status, tc.authCalled)
			}
			if (w.Header().Get("WWW-Authenticate") == "Bearer") != (tc.status == 401) ||
				w.Header().Get("Cache-Control") != "private, no-store" {
				t.Fatal("incorrect authentication challenge or private caching header")
			}
		})
	}
}

func TestSafeFailures(t *testing.T) {
	verified := actor(t)
	const secret = "adapter secret never exposed"
	var concealed string
	for _, tc := range []struct {
		name    string
		a       Actor
		authErr error
		sendErr error
		code    int
		reason  string
		retry   string
	}{
		{"bad credentials", verified, ErrUnauthenticated, nil, 401, "unauthenticated", "no_retry"},
		{"empty actor", Actor{}, nil, nil, 401, "unauthenticated", "no_retry"},
		{"authority failure", verified, errors.New(secret), nil, 503, "unavailable", "retry_with_backoff"},
		{"absent", verified, nil, ErrNotFound, 404, "not_found", "no_retry"},
		{"concealed", verified, nil, fmt.Errorf("%s: %w", secret, ErrNotFound), 404, "not_found", "no_retry"},
		{"disclosable denial", verified, nil, ErrDenied, 403, "permission_denied", "no_retry"},
		{"payload conflict", verified, nil, ErrConflict, 409, "conflict", "no_retry"},
		{"rate limited", verified, nil, ErrRateLimited, 429, "resource_exhausted", "retry_with_hint"},
		{"request invalid", verified, nil, ErrInvalidRequest, 400, "invalid_request", "no_retry"},
		{"send authority unavailable", verified, nil, ErrUnavailable, 503, "unavailable", "retry_with_backoff"},
		{"send timed out", verified, nil, context.DeadlineExceeded, 503, "unavailable", "retry_with_backoff"},
		{"unexpected error", verified, nil, errors.New(secret), 500, "internal", "no_retry"},
		{"missing receipt", verified, nil, nil, 500, "internal", "no_retry"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := run(t, authFunc(func(context.Context, string) (Actor, error) { return tc.a, tc.authErr }),
				sendFunc(func(context.Context, SendCommand) (SendReceipt, error) { return SendReceipt{}, tc.sendErr }),
				makeRequest(http.MethodPost, fixturePath, `{"body":"ok"}`))
			var got publicError
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != tc.code ||
				got != (publicError{tc.reason, tc.retry}) || strings.Contains(w.Body.String(), secret) {
				t.Fatalf("unexpected public failure: %d, %s (%v)", w.Code, w.Body, err)
			}
			if tc.name == "absent" {
				concealed = w.Body.String()
			}
			if tc.name == "concealed" && w.Body.String() != concealed {
				t.Fatal("absent and concealed response bytes diverged")
			}
		})
	}
	w := run(t, authFunc(func(context.Context, string) (Actor, error) { return verified, nil }),
		sendFunc(func(context.Context, SendCommand) (SendReceipt, error) {
			t.Fatal("cross-tenant request reached sender")
			return SendReceipt{}, nil
		}), makeRequest(http.MethodPost, strings.Replace(fixturePath, "tenant-a", "tenant-b", 1), `{"body":"ok"}`))
	if w.Body.String() != concealed {
		t.Fatal("cross-tenant concealment must use the same public response bytes")
	}
}

func TestBudgetBoundaryAndCancellation(t *testing.T) {
	verified := actor(t)
	accepted := receipt(t, false)
	for _, text := range []string{strings.Repeat("x", MaxEncodedBodyBytes-2), ""} {
		body, _ := json.Marshal(map[string]string{"body": text})
		w := run(t, authFunc(func(context.Context, string) (Actor, error) { return verified, nil }),
			sendFunc(func(_ context.Context, cmd SendCommand) (SendReceipt, error) {
				if cmd.Body != text {
					t.Error("decoded message body changed")
				}
				return accepted, nil
			}), makeRequest(http.MethodPost, fixturePath, string(body)))
		if w.Code != 202 || strings.Contains(w.Body.String(), "PERSISTED") {
			t.Fatalf("valid request or exact milestones rejected: %d %s", w.Code, w.Body)
		}
	}
	req := makeRequest(http.MethodPost, fixturePath, `{"body":"ok"}`)
	h, err := NewSendHandler(authFunc(func(ctx context.Context, _ string) (Actor, error) {
		<-ctx.Done()
		return verified, nil
	}), sendFunc(func(context.Context, SendCommand) (SendReceipt, error) {
		t.Fatal("timed-out authentication reached sender")
		return SendReceipt{}, nil
	}), time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 503 {
		response, _ := io.ReadAll(w.Result().Body)
		t.Fatalf("late auth result returned %d: %s", w.Code, response)
	}
	if h, err := NewSendHandler(nil, nil, 0); h != nil || !errors.Is(err, ErrUnavailable) {
		t.Fatal("misconfigured server must not create a send handler")
	}
}
