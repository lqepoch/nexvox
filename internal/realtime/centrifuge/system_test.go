package centrifuge

import (
	"context"
	"sync/atomic"
	"testing"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestSystemOwnedPublicationAndFreshSubscriptionAreExact(t *testing.T) {
	const topic = "v1:sy:team-a:primary:general"
	key, err := parseTypedTopic(topic)
	if err != nil || key.Kind() != channel.KindSystem {
		t.Fatal("exact System topic rejected")
	}
	var calls atomic.Int32
	a, endpoint := startFixture(t, Config{
		Authenticate: trustedFixture,
		TypedSubscriptions: map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindSystem: func(ctx context.Context, subject Subject, got channel.RoutingKey) error {
			calls.Add(1)
			if _, ok := ctx.Deadline(); !ok || subject.TenantID != "team-a" || got != key {
				return context.Canceled
			}
			return nil
		}},
	})
	foreign := openFixture(t, endpoint)
	checkReply(t, foreign, 1, "connect", map[string]any{"token": "team-b"}, true)
	checkReply(t, foreign, 2, "subscribe", map[string]any{"channel": topic}, false)
	peer := openFixture(t, endpoint)
	checkReply(t, peer, 1, "connect", map[string]any{"token": "team-a"}, true)
	for i, body := range []map[string]any{
		{"channel": allowedChannel},
		{"channel": "v1:tr:team-a:primary:general"},
		{"channel": topic + ":extra"},
		{"channel": topic, "recoverable": true},
		{"channel": topic, "positioned": true},
		{"channel": topic, "join_leave": true},
	} {
		checkReply(t, peer, i+2, "subscribe", body, false)
	}
	if calls.Load() != 0 {
		t.Fatal("foreign, unsupported or unrelated topic consulted System policy")
	}
	checkReply(t, peer, 8, "subscribe", map[string]any{"channel": topic}, true)
	checkReply(t, peer, 9, "publish", map[string]any{"channel": topic, "data": map[string]string{"marker": "denied"}}, false)
	if calls.Load() != 1 {
		t.Fatal("expected only one System subscription policy check")
	}
	const payload = `{"event":"fixture-system","text":"owned 世界","extra":[1,2]}`
	if err := a.PublishSystem(t.Context(), key, []byte(payload)); err != nil {
		t.Fatalf("trusted System publish failed: %v", err)
	}
	checkPush(t, peer, topic, payload)
	wrongKind, err := parseTypedTopic("v1:tr:team-a:primary:general")
	if err != nil || a.PublishSystem(t.Context(), wrongKind, []byte(payload)) == nil {
		t.Fatal("System publication accepted unrelated kind")
	}
	for i, command := range []string{"history", "presence", "presence_stats"} {
		id := 10 + i
		if err := peer.WriteJSON(map[string]any{"id": id, command: map[string]any{"channel": topic}}); err != nil {
			t.Fatal("could not send scoped unsupported command")
		}
		if resp := readMessage(t, peer); resp.ID != id || resp.Error == nil || resp.Error.Code != upstream.ErrorNotAvailable.Code {
			t.Fatalf("unexpected System %s response", command)
		}
	}

	disabled, endpoint := startFixture(t, Config{Authenticate: trustedFixture})
	none := openFixture(t, endpoint)
	checkReply(t, none, 1, "connect", map[string]any{"token": "team-a"}, true)
	checkReply(t, none, 2, "subscribe", map[string]any{"channel": topic}, false)
	if disabled.PublishSystem(t.Context(), key, []byte(payload)) == nil {
		t.Fatal("System publication succeeded without explicit configuration")
	}
}
