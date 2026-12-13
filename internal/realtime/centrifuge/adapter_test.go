package centrifuge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/gorilla/websocket"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

const (
	allowedChannel = "world:team-a:primary:general"
	testIODeadline = 3 * time.Second
)

func TestTransportProtocol(t *testing.T) {
	aliceKey := worldKey(t, allowedChannel)
	a, endpoint := startFixture(t, Config{
		Authenticate: trustedFixture,
		AuthorizeSubscribe: func(_ context.Context, _ Subject, key channel.WorldChannelKey) error {
			if key.Channel().String() == "general" {
				return nil
			}
			return errors.New("no grant")
		},
	})
	for _, token := range []string{"", "unknown", "incomplete", "expired"} {
		t.Run("deny-"+token, func(t *testing.T) {
			conn := openFixture(t, endpoint)
			checkReply(t, conn, 1, "connect", map[string]any{"token": token}, false)
		})
	}

	t.Run("other tenant cannot use the same alias", func(t *testing.T) {
		conn := openFixture(t, endpoint)
		checkReply(t, conn, 1, "connect", map[string]any{"token": "team-b"}, true)
		bobTopic := "world:team-b:primary:general"
		checkReply(t, conn, 2, "subscribe", map[string]any{"channel": bobTopic}, true)
		// The next reply fences native subscription setup before testing fanout.
		// 下一条响应确认原生订阅设置已完成，再验证跨租户推送。
		checkReply(t, conn, 3, "subscribe", map[string]any{"channel": allowedChannel}, false)
		checkReply(t, conn, 4, "subscribe", map[string]any{"channel": "general"}, false)
		alice := openFixture(t, endpoint)
		checkReply(t, alice, 1, "connect", map[string]any{"token": "team-a"}, true)
		checkReply(t, alice, 2, "subscribe", map[string]any{"channel": allowedChannel}, true)
		checkReply(t, alice, 3, "subscribe", map[string]any{"channel": bobTopic}, false)

		if err := a.Publish(t.Context(), aliceKey, []byte(`{"team":"a"}`)); err != nil {
			t.Fatal(err)
		}
		if err := a.Publish(t.Context(), worldKey(t, bobTopic), []byte(`{"team":"b"}`)); err != nil {
			t.Fatal(err)
		}
		if err := a.Publish(t.Context(), aliceKey, []byte(`{"team":"a","last":true}`)); err != nil {
			t.Fatal(err)
		}
		checkPush(t, alice, allowedChannel, `{"team":"a"}`)
		checkPush(t, alice, allowedChannel, `{"team":"a","last":true}`)
		checkPush(t, conn, bobTopic, `{"team":"b"}`)
	})

	t.Run("authorized subscriber receives only server publication", func(t *testing.T) {
		conn := openFixture(t, endpoint)
		checkReply(t, conn, 1, "connect", map[string]any{"token": "team-a"}, true)
		checkReply(t, conn, 2, "subscribe", map[string]any{"channel": "world:team-a:primary:no-grant"}, false)
		checkReply(t, conn, 3, "subscribe", map[string]any{"channel": allowedChannel}, true)
		checkReply(t, conn, 4, "publish", map[string]any{"channel": allowedChannel, "data": map[string]int{"number": 99}}, false)

		ctx, cancel := context.WithTimeout(t.Context(), testIODeadline)
		defer cancel()
		if err := a.Publish(ctx, aliceKey, []byte(`{"number":7}`)); err != nil {
			t.Fatal(err)
		}
		checkPush(t, conn, allowedChannel, `{"number":7}`)
	})
}

type recordingDiagnostics chan logging.Event

func (r recordingDiagnostics) TryLog(event logging.Event) {
	select {
	case r <- event:
	default:
	}
}

type discardDiagnostics struct{}

func (discardDiagnostics) TryLog(logging.Event) {}

func TestAdmissionDiagnostics(t *testing.T) {
	for _, mode := range []string{"recorded", "discarded", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			events := make(chan logging.Event, 16)
			var diagnostics DiagnosticRecorder
			switch mode {
			case "recorded":
				diagnostics = recordingDiagnostics(events)
			case "discarded":
				diagnostics = discardDiagnostics{}
			}
			var wireLog bytes.Buffer
			logger, err := logging.New(logging.Config{Level: logging.Full}, &wireLog)
			if err != nil {
				t.Fatal(err)
			}
			policyCalls := make(chan struct{}, 4)
			_, endpoint := startFixture(t, Config{
				Authenticate: func(ctx context.Context, token string) (Subject, error) {
					if token == "fixture-untrusted-credential" {
						return Subject{}, errors.New("fixture private verifier detail")
					}
					return trustedFixture(ctx, token)
				},
				AuthorizeSubscribe: func(_ context.Context, _ Subject, key channel.WorldChannelKey) error {
					select {
					case policyCalls <- struct{}{}:
					default:
						return errors.New("unexpected policy invocation")
					}
					if key.Channel().String() != "general" {
						return errors.New("fixture private policy detail")
					}
					return nil
				},
				Diagnostics: diagnostics,
			})
			checkEvent := func(allowed, expected bool) {
				t.Helper()
				if expected && mode == "recorded" {
					want := logging.Event{Module: logging.Realtime, Code: logging.RequestRejected, Reason: logging.NotAllowed}
					if allowed {
						want = logging.Event{Module: logging.Realtime, Code: logging.WorkCompleted}
					}
					select {
					case got := <-events:
						if got != want {
							t.Fatalf("diagnostic event = %+v, want %+v", got, want)
						}
						if err := logger.Emit(got); err != nil {
							t.Fatal(err)
						}
					default:
						t.Fatal("adapter callback did not record before the wire reply")
					}
				}
				select {
				case <-events:
					t.Fatal("unexpected extra diagnostic event")
				default:
				}
			}
			for _, token := range []string{"", "fixture-untrusted-credential"} {
				conn := openFixture(t, endpoint)
				checkReply(t, conn, 1, "connect", map[string]any{"token": token}, false)
				checkEvent(false, true)
			}
			conn := openFixture(t, endpoint)
			checkReply(t, conn, 1, "connect", map[string]any{"token": "team-a"}, true)
			checkEvent(true, true)
			checkReply(t, conn, 2, "subscribe", map[string]any{"channel": "world:team-b:primary:general"}, false)
			checkEvent(false, true)
			if len(policyCalls) != 0 {
				t.Fatal("foreign scope reached policy")
			}
			checkReply(t, conn, 3, "subscribe", map[string]any{"channel": "world:team-a:primary:no-grant"}, false)
			checkEvent(false, true)
			checkReply(t, conn, 4, "subscribe", map[string]any{"channel": allowedChannel}, true)
			checkEvent(true, true)
			if len(policyCalls) != 2 {
				t.Fatal("same-scope policy did not run exactly twice")
			}
			checkReply(t, conn, 5, "publish", map[string]any{"channel": allowedChannel, "data": "fixture-private-body"}, false)
			checkEvent(false, false)
			var gotLines int
			for _, line := range strings.Split(strings.TrimSuffix(wireLog.String(), "\n"), "\n") {
				if line == "" {
					continue
				}
				gotLines++
				var fields map[string]string
				if err := json.Unmarshal([]byte(line), &fields); err != nil {
					t.Fatal("unexpected diagnostic JSON shape")
				}
				want := map[string]string{"time": fields["time"], "component": "realtime", "severity": "info", "event": "work_completed"}
				if fields["event"] == "request_rejected" {
					want["event"], want["severity"], want["reason"] = "request_rejected", "warning", "not_allowed"
				}
				if _, err := time.Parse(time.RFC3339Nano, fields["time"]); err != nil || !maps.Equal(fields, want) {
					t.Fatal("unexpected fields in Full diagnostics")
				}
			}
			wantLines := 0
			if mode == "recorded" {
				wantLines = 6
			}
			if gotLines != wantLines {
				t.Fatalf("Full diagnostic count = %d, want %d", gotLines, wantLines)
			}
		})
	}
}

func TestFailClosedDefaults(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("missing authenticator did not fail construction")
	}
	a, endpoint := startFixture(t, Config{Authenticate: trustedFixture})
	if err := a.Publish(t.Context(), channel.WorldChannelKey{}, []byte(`{}`)); err == nil {
		t.Fatal("unqualified channel accepted by publisher")
	}
	conn := openFixture(t, endpoint)
	checkReply(t, conn, 1, "connect", map[string]any{"token": "team-a"}, true)
	checkReply(t, conn, 2, "subscribe", map[string]any{"channel": allowedChannel}, false)
	checkReply(t, conn, 3, "publish", map[string]any{"channel": allowedChannel, "data": 5}, false)
	if err := a.Publish(t.Context(), worldKey(t, allowedChannel), []byte("not JSON")); err == nil {
		t.Fatal("invalid JSON publication did not fail")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := a.Publish(ctx, worldKey(t, allowedChannel), []byte(`{}`)); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled publication returned %v", err)
	}
}

func TestWebsocketOriginPolicy(t *testing.T) {
	_, endpoint := startFixture(t, Config{Authenticate: trustedFixture})
	dialer := websocket.Dialer{HandshakeTimeout: testIODeadline}
	conn, response, err := dialer.DialContext(t.Context(), endpoint, http.Header{"Origin": {"http://different.invalid"}})
	if conn != nil {
		conn.Close()
	}
	if response != nil {
		defer response.Body.Close()
	}
	if err == nil || response == nil || response.StatusCode != http.StatusForbidden {
		t.Fatalf("expected origin rejection: response %v, error %v", response, err)
	}
}

func trustedFixture(_ context.Context, token string) (Subject, error) {
	now := time.Now()
	switch token {
	case "team-a", "team-b":
		return Subject{TenantID: token, UserID: "same-user", ExpiresAt: now.Add(time.Minute)}, nil
	case "incomplete":
		return Subject{UserID: "same-user", ExpiresAt: now.Add(time.Minute)}, nil
	case "expired":
		return Subject{TenantID: "team-a", UserID: "same-user", ExpiresAt: now.Add(-time.Minute)}, nil
	default:
		return Subject{}, errors.New("credential rejected")
	}
}

func startFixture(t *testing.T, cfg Config) (*Adapter, string) {
	t.Helper()
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(a)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testIODeadline)
		defer cancel()
		if err := a.Shutdown(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
		srv.Close()
	})
	return a, "ws" + strings.TrimPrefix(srv.URL, "http")
}

type fixtureConn struct {
	*websocket.Conn
	frame *json.Decoder
}

func openFixture(t *testing.T, endpoint string) *fixtureConn {
	t.Helper()
	dialer := websocket.Dialer{HandshakeTimeout: testIODeadline}
	conn, _, err := dialer.DialContext(t.Context(), endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return &fixtureConn{Conn: conn}
}

type wireReply struct {
	ID    int                    `json:"id"`
	Error *struct{ Code uint32 } `json:"error"`
	Push  *struct {
		Channel string `json:"channel"`
		Pub     struct{ Data json.RawMessage }
	} `json:"push"`
}

func checkReply(t *testing.T, conn *fixtureConn, id int, command string, body map[string]any, allowed bool) {
	t.Helper()
	if err := conn.SetWriteDeadline(time.Now().Add(testIODeadline)); err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteJSON(map[string]any{"id": id, command: body}); err != nil {
		t.Fatal(err)
	}
	msg := readMessage(t, conn)
	if msg.ID != id {
		t.Fatalf("reply for command %s has id %d, want %d", command, msg.ID, id)
	}
	if allowed && msg.Error != nil {
		t.Fatalf("unexpected denial of %s: %+v", command, msg.Error)
	}
	if !allowed && (msg.Error == nil || msg.Error.Code != upstream.ErrorPermissionDenied.Code) {
		t.Fatalf("expected permission denial for %s, got %+v", command, msg.Error)
	}
}

func readMessage(t *testing.T, conn *fixtureConn) wireReply {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(testIODeadline)); err != nil {
		t.Fatal(err)
	}
	// Upstream may batch multiple JSON values in a single WebSocket frame.
	// 上游可能在一个 WebSocket 帧中批量发送多个 JSON 值。
	if conn.frame == nil || !conn.frame.More() {
		kind, payload, err := conn.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		if kind != websocket.TextMessage {
			t.Fatalf("expected text message, got frame type %d", kind)
		}
		conn.frame = json.NewDecoder(bytes.NewReader(payload))
	}
	var msg wireReply
	if err := conn.frame.Decode(&msg); err != nil {
		t.Fatal(err)
	}
	return msg
}

func TestWorldTopic(t *testing.T) {
	topic := "world:" + strings.Repeat("A", channel.MaxIDBytes) + ":Main_World:General-1"
	key := worldKey(t, topic)
	if value, err := WorldTopic(key); err != nil || value != topic {
		t.Fatalf("round trip = %q, %v", value, err)
	}
	if _, err := WorldTopic(channel.WorldChannelKey{}); err == nil {
		t.Fatal("unqualified topic accepted")
	}
	for _, invalid := range []string{
		"", "general", "room:tenant:world:channel", "world:tenant:world",
		"world::world:channel", "world:tenant::channel", "world:tenant:world:",
		"world:tenant:world:channel:extra", "world:tenant:world:with space",
		"world:tenant:world:频道", "world:" + strings.Repeat("a", maxChannelSize),
	} {
		if _, err := parseWorldTopic(invalid); err == nil {
			t.Errorf("invalid topic accepted: %q", invalid)
		}
	}
}

func worldKey(t *testing.T, topic string) channel.WorldChannelKey {
	t.Helper()
	key, err := parseWorldTopic(topic)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func checkPush(t *testing.T, conn *fixtureConn, topic, data string) {
	t.Helper()
	msg := readMessage(t, conn)
	if msg.Push == nil || msg.Push.Channel != topic || string(msg.Push.Pub.Data) != data {
		t.Fatalf("unexpected push: %+v", msg.Push)
	}
}

func TestProtectedAdmissionRejectsIncompleteOrCanceledOwner(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		name        string
		owner       context.Context
		release     bool
		accepted    bool
		wantRelease int
	}{
		{"closed", t.Context(), false, false, 0},
		{"no release", t.Context(), false, true, 0},
		{"no owner", nil, true, true, 1},
		{"canceled owner", canceled, true, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			releases := 0
			var complete func()
			if tc.release {
				complete = func() { releases++ }
			}
			cfg := ProtectedWorldConfig{Admit: func() (context.Context, func(), bool) {
				return tc.owner, complete, tc.accepted
			}}
			owner, release := cfg.acquire()
			if owner != nil || release != nil || releases != tc.wantRelease {
				t.Fatal("malformed protected admission did not fail closed")
			}
		})
	}
}

func TestProtectedWorldHasNoLegacyOrUnsealedFallback(t *testing.T) {
	bind := func(context.Context, string) (identity.SessionReference, error) {
		return identity.SessionReference{}, nil
	}
	policy := func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error { return nil }
	guard := &ProtectedWorldConfig{Bind: bind, Authorize: policy, Admit: func() (context.Context, func(), bool) {
		return context.Background(), func() {}, true
	}}
	for _, cfg := range []Config{
		{ProtectedWorld: &ProtectedWorldConfig{Bind: bind}},
		{ProtectedWorld: &ProtectedWorldConfig{Bind: bind, Authorize: policy}},
		{ProtectedWorld: &ProtectedWorldConfig{Authorize: policy}},
		{ProtectedWorld: guard, Authenticate: trustedFixture},
		{ProtectedWorld: guard, AttachBroker: func(*upstream.Node) (func(), error) { return func() {}, nil }},
		{ProtectedWorld: guard, AuthorizeSubscribe: func(context.Context, Subject, channel.WorldChannelKey) error { return nil }},
		{ProtectedWorld: guard, TypedSubscriptions: map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindTrade: func(context.Context, Subject, channel.RoutingKey) error { return nil }}},
		{ProtectedWorld: guard, TypedSubscriptions: map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindAlliance: func(context.Context, Subject, channel.RoutingKey) error { return nil }}},
		{ProtectedWorld: guard, TypedSubscriptions: map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindGuild: func(context.Context, Subject, channel.RoutingKey) error { return nil }}},
		{ProtectedWorld: guard, TypedSubscriptions: map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindParty: func(context.Context, Subject, channel.RoutingKey) error { return nil }}},
		{ProtectedWorld: guard, TypedSubscriptions: map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindRaid: func(context.Context, Subject, channel.RoutingKey) error { return nil }}},
		{ProtectedWorld: guard, TypedSubscriptions: map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindMap: func(context.Context, Subject, channel.RoutingKey) error { return nil }}},
		{ProtectedWorld: guard, TypedSubscriptions: map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindProximity: func(context.Context, Subject, channel.RoutingKey) error { return nil }}},
		{ProtectedWorld: guard, TypedSubscriptions: map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindSystem: func(context.Context, Subject, channel.RoutingKey) error { return nil }}},
	} {
		if a, err := New(cfg); err == nil || a != nil {
			t.Fatal("ambiguous or incomplete protected world configuration")
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	legacy := func(context.Context, string) (Subject, error) {
		t.Fatal("unsealed protected reference fell back to legacy authentication")
		return Subject{}, nil
	}
	if _, err := authenticateConnection(ctx, legacy, *guard, "synthetic"); err != upstream.ErrorPermissionDenied {
		t.Fatal("protected mode accepted an unsealed reference")
	}
}
