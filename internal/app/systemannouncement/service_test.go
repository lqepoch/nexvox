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
	definition, _ := channel.NewChannelDefinition(key, 1, channel.ChannelActive)
	cfg := Config{Definition: definition, SenderID: "service-42", ViewerAccount: "player-42", PublicationsPerWindow: 1, Window: time.Second, Timeout: time.Second,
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
		if calls == 1 && string(data) != want || route != cfg.Definition.Key() {
			t.Fatalf("bad routed frame: %s", data)
		}
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	world, _ := channel.NewRoutingKey(channel.KindWorld, writer.Scope, cfg.Definition.Key().ID())
	tenant, _ := channel.ParseTenantID("foreign")
	foreign, _ := channel.NewWorldScope(tenant, writer.Scope.World())
	foreignRoute, _ := channel.NewRoutingKey(channel.KindSystem, foreign, cfg.Definition.Key().ID())
	for _, tc := range []struct {
		actor Writer
		key   channel.RoutingKey
	}{
		{Writer{writer.Scope, viewer.Account, writer.ExpiresAt}, cfg.Definition.Key()},
		{Writer{foreign, writer.SenderID, writer.ExpiresAt}, cfg.Definition.Key()},
		{Writer{writer.Scope, writer.SenderID, *now}, cfg.Definition.Key()},
		{writer, world}, {writer, foreignRoute},
	} {
		if id, err := s.Announce(ctx, tc.actor, tc.key, "x"); id != (message.ID{}) || err != ErrDenied {
			t.Fatalf("unexpected authority: %v", err)
		}
	}
	if s.AuthorizeSubscribe(ctx, viewer, cfg.Definition.Key()) != nil ||
		s.AuthorizeSubscribe(ctx, Viewer{viewer.Scope, writer.SenderID, viewer.ExpiresAt}, cfg.Definition.Key()) != ErrDenied ||
		s.AuthorizeSubscribe(ctx, viewer, world) != ErrDenied ||
		s.AuthorizeSubscribe(ctx, viewer, foreignRoute) != ErrDenied ||
		s.AuthorizeSubscribe(ctx, Viewer{viewer.Scope, viewer.Account, *now}, cfg.Definition.Key()) != ErrDenied {
		t.Fatal("view authority broadened")
	}
	if id, err := s.Announce(ctx, writer, cfg.Definition.Key(), strings.Repeat("<", publication.MaxBytes/2)); id != (message.ID{}) || err != ErrInvalid {
		t.Fatalf("escaped oversize: %v", err)
	}
	if id, err := s.Announce(ctx, writer, cfg.Definition.Key(), "<你好>"); id.String() != "msg" || err != nil || calls != 1 {
		t.Fatalf("publish: %v, count %d", err, calls)
	}
	var limited RateLimited
	if _, err := s.Announce(ctx, writer, cfg.Definition.Key(), "other"); !errors.As(err, &limited) || limited.RetryAfter != time.Second || calls != 1 {
		t.Fatalf("quota: %v", err)
	}
	*now = now.Add(time.Second)
	if _, err := s.Announce(ctx, writer, cfg.Definition.Key(), "after"); err != nil || calls != 2 {
		t.Fatalf("quota did not renew: %v", err)
	}
	*now = now.Add(-time.Nanosecond)
	if _, err := s.Announce(ctx, writer, cfg.Definition.Key(), "rollback"); err != ErrUnavailable || calls != 2 {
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
			if id, err := s.Announce(ctx, writer, cfg.Definition.Key(), "announcement"); id != (message.ID{}) || err != tc.want || calls != tc.calls {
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
	if s.AuthorizeSubscribe(ctx, viewer, cfg.Definition.Key()) != ErrDenied ||
		s.AuthorizeSubscribe(ctx, Viewer{viewer.Scope, "", viewer.ExpiresAt}, cfg.Definition.Key()) != ErrDenied {
		t.Fatal("writer-only profile exposed viewing")
	}
	if id, err := s.Announce(ctx, writer, cfg.Definition.Key(), "valid"); id.String() != "msg" || err != nil || calls != 1 {
		t.Fatalf("writer-only profile could not publish: %v calls %d", err, calls)
	}
}

func TestSystemRequiresExactActiveDefinition(t *testing.T) {
	cfg, writer, viewer, _ := fixture(t)
	key, valid := cfg.ConfiguredRoute()
	if !valid || key != cfg.Definition.Key() {
		t.Fatal("missing active bootstrap definition")
	}
	archived, _ := channel.NewChannelDefinition(key, 2, channel.ChannelArchived)
	wrong, _ := channel.NewRoutingKey(channel.KindTrade, key.Scope(), key.ID())
	trade, _ := channel.NewChannelDefinition(wrong, 1, channel.ChannelActive)
	var calls int
	pub := sink(func(context.Context, channel.RoutingKey, []byte) error { calls++; return nil })
	for _, d := range []channel.ChannelDefinition{{}, archived, trade} {
		invalid := cfg
		invalid.Definition = d
		if got, ok := invalid.ConfiguredRoute(); ok || got != (channel.RoutingKey{}) {
			t.Fatal("invalid definition exposed a key")
		}
		if service, err := New(invalid, pub); service != nil || err != ErrInvalid {
			t.Fatal("invalid definition constructed authority", err)
		}
	}
	if calls != 0 {
		t.Fatal("rejected configuration called publisher")
	}
	owner, err := New(cfg, pub)
	if err != nil {
		t.Fatal(err)
	}
	id, _ := channel.ParseChannelID("different")
	other, _ := channel.NewRoutingKey(channel.KindSystem, key.Scope(), id)
	if _, err := owner.Announce(t.Context(), writer, other, "valid"); err != ErrDenied {
		t.Fatal("definition did not fence writer", err)
	}
	if err := owner.AuthorizeSubscribe(t.Context(), viewer, other); err != ErrDenied {
		t.Fatal("definition did not fence viewer", err)
	}
	if _, err := owner.Announce(t.Context(), writer, key, "valid"); err != nil || calls != 1 {
		t.Fatal("active exact route was not published", err)
	}
}
