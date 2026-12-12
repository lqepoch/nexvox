package systemannouncement

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/publication"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type sink func(context.Context, channel.RoutingKey, []byte) error

func (s sink) PublishSystem(ctx context.Context, route channel.RoutingKey, payload []byte) error {
	return s(ctx, route, payload)
}

func fixture(t *testing.T) (Config, Writer, Viewer, *time.Time) {
	t.Helper()
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	id, _ := channel.ParseChannelID("news")
	scope, _ := channel.NewWorldScope(tenant, world)
	key, _ := channel.NewRoutingKey(channel.KindSystem, scope, id)
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	cfg := Config{Route: key, SenderID: "service-42", ViewerAccount: "player-42", PublicationsPerWindow: 1, Window: time.Second, Timeout: time.Second,
		Now: func() time.Time { return now }, NewID: func(context.Context) (message.ID, error) { return message.ParseID("msg") },
		CheckContent: func(context.Context, Writer, channel.RoutingKey, string) error { return nil }}
	return cfg, Writer{scope, cfg.SenderID, now.Add(time.Minute)}, Viewer{scope, cfg.ViewerAccount, now.Add(time.Minute)}, &now
}

func TestExactTrustedFrameAndIndependentAuthority(t *testing.T) {
	cfg, writer, viewer, now := fixture(t)
	calls := 0
	s, err := New(cfg, sink(func(_ context.Context, route channel.RoutingKey, data []byte) error {
		calls++
		want := `{"protocol_version":2,"message_type":"system_announcement","sender_kind":"service","sender_id":"service-42","tenant_id":"tenant","world_id":"world","channel_kind":"system","channel_id":"news","message_id":"msg","body":"\u003c你好\u003e","accepted_at":"2026-12-12T10:00:00Z"}`
		if calls == 1 && string(data) != want || route != cfg.Route {
			t.Fatalf("bad routed frame: %s", data)
		}
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	world, _ := channel.NewRoutingKey(channel.KindWorld, writer.Scope, cfg.Route.ID())
	tenant, _ := channel.ParseTenantID("foreign")
	foreign, _ := channel.NewWorldScope(tenant, writer.Scope.World())
	foreignRoute, _ := channel.NewRoutingKey(channel.KindSystem, foreign, cfg.Route.ID())
	for _, tc := range []struct {
		actor Writer
		key   channel.RoutingKey
	}{
		{Writer{writer.Scope, viewer.Account, writer.ExpiresAt}, cfg.Route},
		{Writer{foreign, writer.SenderID, writer.ExpiresAt}, cfg.Route},
		{Writer{writer.Scope, writer.SenderID, *now}, cfg.Route},
		{writer, world}, {writer, foreignRoute},
	} {
		if id, err := s.Announce(ctx, tc.actor, tc.key, "x"); id != (message.ID{}) || err != ErrDenied {
			t.Fatalf("unexpected authority: %v", err)
		}
	}
	if s.AuthorizeSubscribe(ctx, viewer, cfg.Route) != nil ||
		s.AuthorizeSubscribe(ctx, Viewer{viewer.Scope, writer.SenderID, viewer.ExpiresAt}, cfg.Route) != ErrDenied ||
		s.AuthorizeSubscribe(ctx, viewer, world) != ErrDenied ||
		s.AuthorizeSubscribe(ctx, viewer, foreignRoute) != ErrDenied ||
		s.AuthorizeSubscribe(ctx, Viewer{viewer.Scope, viewer.Account, *now}, cfg.Route) != ErrDenied {
		t.Fatal("view authority broadened")
	}
	if id, err := s.Announce(ctx, writer, cfg.Route, strings.Repeat("<", publication.MaxBytes/2)); id != (message.ID{}) || err != ErrInvalid {
		t.Fatalf("escaped oversize: %v", err)
	}
	if id, err := s.Announce(ctx, writer, cfg.Route, "<你好>"); id.String() != "msg" || err != nil || calls != 1 {
		t.Fatalf("publish: %v, count %d", err, calls)
	}
	var limited RateLimited
	if _, err := s.Announce(ctx, writer, cfg.Route, "other"); !errors.As(err, &limited) || limited.RetryAfter != time.Second || calls != 1 {
		t.Fatalf("quota: %v", err)
	}
	*now = now.Add(time.Second)
	if _, err := s.Announce(ctx, writer, cfg.Route, "after"); err != nil || calls != 2 {
		t.Fatalf("quota did not renew: %v", err)
	}
	*now = now.Add(-time.Nanosecond)
	if _, err := s.Announce(ctx, writer, cfg.Route, "rollback"); err != ErrUnavailable || calls != 2 {
		t.Fatalf("clock rollback: %v", err)
	}
}

func TestNoPublishOnLateOrDeniedAndNoRetryOnBrokerAmbiguity(t *testing.T) {
	cfg, writer, _, now := fixture(t)
	ctx := t.Context()
	for _, tc := range []struct {
		name    string
		content func(context.Context, Writer, channel.RoutingKey, string) error
		broker  error
		want    error
		calls   int
	}{
		{"content", func(context.Context, Writer, channel.RoutingKey, string) error { return ErrDenied }, nil, ErrDenied, 0},
		{"expiry-at-admit", func(context.Context, Writer, channel.RoutingKey, string) error { *now = writer.ExpiresAt; return nil }, nil, ErrDenied, 0},
		{"broker-ambiguous", cfg.CheckContent, errors.New("private provider details"), ErrPublicationUnconfirmed, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			*now = writer.ExpiresAt.Add(-time.Second)
			cfg.CheckContent = tc.content
			calls := 0
			s, err := New(cfg, sink(func(context.Context, channel.RoutingKey, []byte) error { calls++; return tc.broker }))
			if err != nil {
				t.Fatal(err)
			}
			if id, err := s.Announce(ctx, writer, cfg.Route, "announcement"); id != (message.ID{}) || err != tc.want || calls != tc.calls {
				t.Fatalf("result: %v calls %d", err, calls)
			}
		})
	}
}

func TestNoViewerDoesNotDisableWriter(t *testing.T) {
	cfg, writer, viewer, _ := fixture(t)
	cfg.ViewerAccount = ""
	calls := 0
	s, err := New(cfg, sink(func(context.Context, channel.RoutingKey, []byte) error { calls++; return nil }))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if s.AuthorizeSubscribe(ctx, viewer, cfg.Route) != ErrDenied ||
		s.AuthorizeSubscribe(ctx, Viewer{viewer.Scope, "", viewer.ExpiresAt}, cfg.Route) != ErrDenied {
		t.Fatal("writer-only profile exposed viewing")
	}
	if id, err := s.Announce(ctx, writer, cfg.Route, "valid"); id.String() != "msg" || err != nil || calls != 1 {
		t.Fatalf("writer-only profile could not publish: %v calls %d", err, calls)
	}
}
