package localchat

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/dispatch"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/observability/logging"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

const budget = 3 * time.Second
const webSocketPath = "/connection/websocket"

var sentAt = time.Date(2026, 12, 11, 23, 0, 0, 123, time.UTC)

func channelFor(t *testing.T, tenant string) channel.WorldChannelKey {
	t.Helper()
	id, err := channel.ParseTenantID(tenant)
	if err != nil {
		t.Fatal(err)
	}
	world, _ := channel.ParseWorldID("world")
	topic, _ := channel.ParseChannelID("channel")
	scope, err := channel.NewWorldChannelKey(id, world, topic)
	if err != nil {
		t.Fatal(err)
	}
	return scope
}

func baseConfig(tenant channel.TenantID) Config {
	var seq atomic.Uint64
	return Config{
		Memory: memory.Config{MaxRecords: 10, MaxAttempts: 2, Now: time.Now},
		Send: send.Config{
			Timeout: time.Second,
			Now:     func() time.Time { return sentAt },
			NewID: func(context.Context) (message.ID, error) {
				return message.ParseID(fmt.Sprintf("proof-%04d", seq.Add(1)))
			},
		},
		Dispatch: dispatch.Config{Tenant: tenant, WorkerID: "local-worker", BatchSize: 4,
			Lease: time.Second, PublishTimeout: 200 * time.Millisecond, RetryDelay: 10 * time.Millisecond},
	}
}

func serveLoopback(t *testing.T, chat *Chat) (*http.Client, string) {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(httpapi.SendMessagePath, chat.SendHandler())
	mux.Handle("GET "+webSocketPath, chat.WebSocketHandler())
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: budget, ReadTimeout: budget, WriteTimeout: budget}
	exited := make(chan error, 1)
	go func() { exited <- server.Serve(listener) }()
	client := &http.Client{Timeout: budget, Transport: &http.Transport{}}
	t.Cleanup(func() {
		client.CloseIdleConnections()
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		if err := chat.Close(ctx); err != nil {
			t.Errorf("chat shutdown: %v", err)
		}
		if err := server.Shutdown(ctx); err != nil {
			t.Errorf("HTTP shutdown: %v", err)
			_ = server.Close()
		}
		select {
		case err := <-exited:
			if !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("HTTP serve: %v", err)
			}
		case <-ctx.Done():
			t.Error("HTTP serve did not exit")
		}
	})
	return client, listener.Addr().String()
}

type response struct {
	MessageID  string   `json:"messageId"`
	Milestones []string `json:"milestones"`
	Reason     string   `json:"reason"`
}

func post(t *testing.T, client *http.Client, endpoint string, scope channel.WorldChannelKey, token, key, body string) (int, response) {
	t.Helper()
	encoded, err := json.Marshal(map[string]string{"body": body})
	if err != nil {
		t.Fatal(err)
	}
	path := fmt.Sprintf("/v1/tenants/%s/worlds/%s/channels/%s/messages",
		scope.Tenant().String(), scope.World().String(), scope.Channel().String())
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+endpoint+path, bytes.NewReader(encoded))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", key)
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	result, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer result.Body.Close()
	var value response
	if strings.HasPrefix(result.Header.Get("Content-Type"), "application/json") {
		if err := json.NewDecoder(result.Body).Decode(&value); err != nil {
			t.Fatal(err)
		}
	}
	return result.StatusCode, value
}

type frame struct {
	ID    int                    `json:"id"`
	Error *struct{ Code uint32 } `json:"error"`
	Push  *struct {
		Channel string `json:"channel"`
		Pub     *struct{ Data json.RawMessage }
	} `json:"push"`
}

func nextFrame(t *testing.T, conn *websocket.Conn) frame {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(budget)); err != nil {
		t.Fatal(err)
	}
	_, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	var value frame
	if err := json.Unmarshal(data, &value); err != nil {
		t.Fatalf("decode realtime frame: %v", err)
	}
	return value
}

func wsCommand(t *testing.T, conn *websocket.Conn, id int, op string, params map[string]string, allowed bool) {
	t.Helper()
	if err := conn.SetWriteDeadline(time.Now().Add(budget)); err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteJSON(map[string]any{"id": id, op: params}); err != nil {
		t.Fatal(err)
	}
	got := nextFrame(t, conn)
	if got.ID != id || (got.Error == nil) != allowed {
		t.Fatalf("%s response = %+v, want allow=%t", op, got, allowed)
	}
}

func TestLoopbackPOSTReplayDispatchAndShutdown(t *testing.T) {
	scope := channelFor(t, "local")
	foreign := channelFor(t, "foreign")
	cfg := baseConfig(scope.Tenant())
	allowed := send.VerifiedActor{Tenant: scope.Tenant(), Subject: "local-account"}
	denied := send.VerifiedActor{Tenant: scope.Tenant(), Subject: "blocked-account"}
	cfg.Verify = func(_ context.Context, token string) (Identity, error) {
		id := Identity{Actor: allowed, ExpiresAt: time.Now().Add(time.Minute)}
		switch token {
		case "fixture":
		case "blocked":
			id.Actor = denied
		case "foreign":
			id.Actor.Tenant = foreign.Tenant()
		case "expired":
			id.ExpiresAt = time.Now().Add(-time.Second)
		default:
			return Identity{}, errors.New("private identity failure")
		}
		return id, nil
	}
	var sendChecks, subscribeChecks atomic.Int64
	var revoked atomic.Bool
	cfg.Check = func(_ context.Context, actor send.VerifiedActor, got channel.WorldChannelKey, action authorization.Action) error {
		if got != scope || (actor != allowed && actor != denied) {
			t.Error("authority received an unexpected actor or channel")
			return authorization.ErrDenied
		}
		switch action {
		case authorization.Publish:
			sendChecks.Add(1)
			if actor != allowed || revoked.Load() {
				return authorization.ErrDenied
			}
		case authorization.Subscribe:
			subscribeChecks.Add(1)
			if actor != allowed {
				return authorization.ErrDenied
			}
		default:
			t.Error("unexpected action")
			return authorization.ErrDenied
		}
		return nil
	}
	chat, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	client, endpoint := serveLoopback(t, chat)

	dialer := websocket.Dialer{HandshakeTimeout: budget}
	ws, _, err := dialer.DialContext(t.Context(), "ws://"+endpoint+webSocketPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	topic, _ := centrifuge.WorldTopic(scope)
	foreignTopic, _ := centrifuge.WorldTopic(foreign)
	wsCommand(t, ws, 1, "connect", map[string]string{"token": "fixture"}, true)
	wsCommand(t, ws, 2, "subscribe", map[string]string{"channel": foreignTopic}, false)
	wsCommand(t, ws, 3, "subscribe", map[string]string{"channel": topic}, true)

	for _, request := range []struct {
		token string
		scope channel.WorldChannelKey
		code  int
	}{
		{"", scope, 401}, {"unknown", scope, 401}, {"expired", scope, 401},
		{"foreign", scope, 401}, {"fixture", foreign, 404}, {"blocked", scope, 403},
	} {
		if status, result := post(t, client, endpoint, request.scope, request.token, "denied-key", "blocked"); status != request.code || result.MessageID != "" {
			t.Fatalf("denied POST %q = %d, %+v", request.token, status, result)
		}
	}

	const body = "Hello <world> 世界"
	status, first := post(t, client, endpoint, scope, "fixture", "same-key", body)
	if status != http.StatusAccepted || first.MessageID != "proof-0002" ||
		!slices.Equal(first.Milestones, []string{"DELIVERY_MILESTONE_ACCEPTED"}) {
		t.Fatalf("POST = %d, %+v", status, first)
	}
	status, replay := post(t, client, endpoint, scope, "fixture", "same-key", body)
	if status != http.StatusAccepted || replay.MessageID != first.MessageID || !slices.Equal(replay.Milestones, first.Milestones) {
		t.Fatalf("replayed POST = %d, %+v", status, replay)
	}
	if code, _ := post(t, client, endpoint, scope, "fixture", "same-key", "changed"); code != http.StatusConflict {
		t.Fatalf("conflicting POST = %d", code)
	}
	revoked.Store(true)
	if code, _ := post(t, client, endpoint, scope, "fixture", "same-key", body); code != http.StatusForbidden {
		t.Fatalf("revoked replay POST = %d", code)
	}
	if sendChecks.Load() != 5 || subscribeChecks.Load() != 1 {
		t.Fatalf("incorrect policy scope: send checks=%d, subscribe checks=%d", sendChecks.Load(), subscribeChecks.Load())
	}
	stats, err := chat.DispatchOnce(t.Context())
	if err != nil || stats != (dispatch.Stats{Claimed: 1, Acknowledged: 1}) {
		t.Fatalf("dispatch = %+v, %v", stats, err)
	}
	published := nextFrame(t, ws)
	if published.Push == nil || published.Push.Pub == nil || published.Push.Channel != topic {
		t.Fatalf("expected publication on %q: %+v", topic, published)
	}
	data := struct {
		MessageID  string    `json:"message_id"`
		Body       string    `json:"body"`
		AcceptedAt time.Time `json:"accepted_at"`
	}{}
	if err := json.Unmarshal(published.Push.Pub.Data, &data); err != nil ||
		data.MessageID != first.MessageID || data.Body != body || !data.AcceptedAt.Equal(sentAt) {
		t.Fatalf("publication = %+v, %v", data, err)
	}
	if stats, err := chat.DispatchOnce(t.Context()); err != nil || stats != (dispatch.Stats{}) {
		t.Fatalf("replay or rejection queued duplicate: %+v, %v", stats, err)
	}

	shutdown, cancel := context.WithTimeout(t.Context(), budget)
	defer cancel()
	closed := make(chan error, 1)
	go func() { closed <- chat.Close(shutdown) }()
	_ = ws.SetReadDeadline(time.Now().Add(budget))
	_, _, err = ws.ReadMessage()
	var netErr net.Error
	if err == nil || (errors.As(err, &netErr) && netErr.Timeout()) {
		t.Fatalf("realtime client was not disconnected by shutdown: %v", err)
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-shutdown.Done():
		t.Fatal("chat did not shut down")
	}
	if status, _ := post(t, client, endpoint, scope, "fixture", "after-stop", "message"); status != http.StatusServiceUnavailable {
		t.Fatalf("closed HTTP POST = %d", status)
	}
	if _, err := chat.DispatchOnce(t.Context()); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed dispatch = %v", err)
	}
}

func TestLoopbackGuardAndRequiredAuthority(t *testing.T) {
	scope := channelFor(t, "local")
	cfg := baseConfig(scope.Tenant())
	if _, err := New(cfg); !errors.Is(err, ErrConfig) {
		t.Fatal("started without an explicit verifier and policy")
	}
	cfg.Verify = func(context.Context, string) (Identity, error) {
		t.Error("nonloopback exchange reached verifier")
		return Identity{}, io.EOF
	}
	cfg.Check = func(context.Context, send.VerifiedActor, channel.WorldChannelKey, authorization.Action) error {
		t.Error("nonloopback exchange reached policy")
		return authorization.ErrDenied
	}
	invalid := cfg
	invalid.Dispatch.BatchSize = 0
	if _, err := New(invalid); !errors.Is(err, ErrConfig) {
		t.Fatal("invalid dispatcher configuration accepted")
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		if err := c.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	for _, h := range []http.Handler{c.SendHandler(), c.WebSocketHandler()} {
		req := httptest.NewRequest(http.MethodPost, "/", nil)
		req.RemoteAddr = "192.0.2.42:8080"
		req.Header.Set("Forwarded", "for=127.0.0.1")
		req.Header.Set("X-Forwarded-For", "127.0.0.1")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != http.StatusForbidden {
			t.Fatalf("nonloopback request bypassed guard: %d", w.Code)
		}
	}
}

type sendDiagnosticLines chan string

func (lines sendDiagnosticLines) Write(p []byte) (int, error) {
	select {
	case lines <- string(p):
		return len(p), nil
	default:
		return 0, io.ErrShortWrite
	}
}

func TestLoopbackReplayDiagnosticsReportOnlyRESTDecision(t *testing.T) {
	const credential, key, body = "owned-fixture-credential", "owned-fixture-key", "owned-fixture-body"
	scope := channelFor(t, "local")
	cfg := baseConfig(scope.Tenant())
	cfg.Verify = func(_ context.Context, token string) (Identity, error) {
		if token != credential {
			return Identity{}, httpapi.ErrUnauthenticated
		}
		return Identity{Actor: send.VerifiedActor{Tenant: scope.Tenant(), Subject: "fixture-actor"}, ExpiresAt: time.Now().Add(time.Minute)}, nil
	}
	cfg.Check = func(context.Context, send.VerifiedActor, channel.WorldChannelKey, authorization.Action) error {
		return nil
	}
	lines := make(sendDiagnosticLines, 8)
	logger, err := logging.New(logging.Config{Level: logging.Full}, lines)
	if err != nil {
		t.Fatal(err)
	}
	pump, err := logging.NewPump(logger, cap(lines))
	if err != nil {
		t.Fatal(err)
	}
	stop := func() {
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		if err := pump.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(stop)
	cfg.Diagnostics = pump
	chat, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	client, endpoint := serveLoopback(t, chat)
	firstCode, first := post(t, client, endpoint, scope, credential, key, body)
	replayCode, replay := post(t, client, endpoint, scope, credential, key, body)
	conflictCode, conflict := post(t, client, endpoint, scope, credential, key, body+" changed")
	if firstCode != http.StatusAccepted || replayCode != http.StatusAccepted ||
		first.MessageID == "" || replay.MessageID != first.MessageID ||
		!slices.Equal(first.Milestones, []string{"DELIVERY_MILESTONE_ACCEPTED"}) ||
		!slices.Equal(replay.Milestones, first.Milestones) ||
		conflictCode != http.StatusConflict || conflict.Reason != "conflict" {
		t.Fatal("REST acceptance, replay or conflict changed")
	}
	// Fence REST handlers before draining their recorder and counting records.
	// 先等待 REST 处理器退出，再排空记录器并计数。
	drain, cancel := context.WithTimeout(t.Context(), budget)
	defer cancel()
	if err := chat.Close(drain); err != nil {
		t.Fatal(err)
	}
	stop()
	for i, expected := range []string{"work_completed", "work_completed", "request_rejected"} {
		select {
		case line := <-lines:
			if strings.Contains(line, credential) || strings.Contains(line, key) || strings.Contains(line, body) ||
				strings.Contains(line, endpoint) || strings.Contains(line, first.MessageID) || strings.Contains(line, "fixture-actor") {
				t.Fatal("REST diagnostics contain fixture data")
			}
			var fields map[string]string
			want := map[string]string{"component": "api", "event": expected, "severity": "info"}
			if i == 2 {
				want["severity"], want["reason"] = "warning", "conflict"
			}
			if err := json.Unmarshal([]byte(line), &fields); err != nil {
				t.Fatal("invalid REST diagnostics")
			}
			if _, err := time.Parse(time.RFC3339Nano, fields["time"]); err != nil {
				t.Fatal("missing diagnostic timestamp")
			}
			delete(fields, "time")
			if !maps.Equal(fields, want) {
				t.Fatal("REST diagnostic includes non-allowlisted or unexpected fields")
			}
		default:
			t.Fatalf("missing REST diagnostic %d", i+1)
		}
	}
	select {
	case <-lines:
		t.Fatal("extra or duplicate diagnostic for the three REST replies")
	default:
	}
}
