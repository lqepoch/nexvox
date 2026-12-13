package centrifuge

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const tradeFixtureTopic = "v1:tr:team-a:primary:general"

func TestTradeTopicExactNamespace(t *testing.T) {
	component := strings.Repeat("A", channel.MaxIDBytes)
	canonical := "v1:tr:" + component + ":" + component + ":" + component
	key, err := parseTypedTopic(canonical)
	if err != nil {
		t.Fatal(err)
	}
	if topic, err := TradeTopic(key); err != nil || topic != canonical || len(topic) != maxChannelSize {
		t.Fatalf("codec did not preserve exact max-size key: %q, %v", topic, err)
	}
	for _, invalid := range []string{
		"", "v1", "trade:team-a:primary:general", allowedChannel,
		"v2:tr:team-a:primary:general", "v1:Tr:team-a:primary:general",
		"v1:world:team-a:primary:general", "v1:tr::primary:general",
		"v1:tr:team-a::general", "v1:tr:team-a:primary:",
		"v1:tr:team-a:primary:general:extra", "v1:tr:team-a:primary:with space", canonical + "A",
	} {
		if got, err := parseTypedTopic(invalid); err == nil || got != (channel.RoutingKey{}) {
			t.Errorf("invalid Trade topic accepted: %q", invalid)
		}
	}
	world, _ := channel.NewRoutingKey(channel.KindWorld, key.Scope(), key.ID())
	for _, wrong := range []channel.RoutingKey{{}, world} {
		if topic, err := TradeTopic(wrong); err == nil || topic != "" {
			t.Fatalf("unexpected encoding for wrong kind: %q", topic)
		}
	}
	if _, err := parseWorldTopic(tradeFixtureTopic); err == nil {
		t.Fatal("Trade aliased legacy World")
	}
}

func TestTradeOptInTransportUsesExactAuthorityAndNeverAliasesWorld(t *testing.T) {
	key, err := parseTypedTopic(tradeFixtureTopic)
	if err != nil {
		t.Fatal(err)
	}
	var tradeChecks, worldChecks atomic.Int32
	a, endpoint := startFixture(t, Config{
		Authenticate: trustedFixture,
		AuthorizeSubscribe: func(_ context.Context, _ Subject, _ channel.WorldChannelKey) error {
			worldChecks.Add(1)
			return nil
		},
		TypedSubscriptions: map[channel.ChannelKind]AuthorizeTypedSubscribe{channel.KindTrade: func(ctx context.Context, subject Subject, requested channel.RoutingKey) error {
			tradeChecks.Add(1)
			if _, ok := ctx.Deadline(); !ok || requested != key || subject.TenantID != "team-a" || subject.UserID != "same-user" {
				return errors.New("no Trade grant")
			}
			return nil
		}},
	})
	trade := openFixture(t, endpoint)
	legacy := openFixture(t, endpoint)
	foreign := openFixture(t, endpoint)
	checkReply(t, trade, 1, "connect", map[string]any{"token": "team-a"}, true)
	checkReply(t, legacy, 1, "connect", map[string]any{"token": "team-a"}, true)
	checkReply(t, foreign, 1, "connect", map[string]any{"token": "team-b"}, true)
	checkReply(t, foreign, 2, "subscribe", map[string]any{"channel": tradeFixtureTopic}, false)
	for i, body := range []map[string]any{
		{"channel": "v2:tr:team-a:primary:general"},
		{"channel": "v1:tr:team-a:primary:general:extra"},
		{"channel": tradeFixtureTopic, "recoverable": true},
		{"channel": tradeFixtureTopic, "positioned": true},
		{"channel": tradeFixtureTopic, "join_leave": true},
	} {
		checkReply(t, trade, 2+i, "subscribe", body, false)
	}
	if tradeChecks.Load() != 0 || worldChecks.Load() != 0 {
		t.Fatal("malformed, unsupported or foreign requests reached authority")
	}
	checkReply(t, trade, 7, "subscribe", map[string]any{"channel": "v1:tr:team-a:other:general"}, false)
	checkReply(t, trade, 8, "subscribe", map[string]any{"channel": tradeFixtureTopic}, true)
	checkReply(t, legacy, 2, "subscribe", map[string]any{"channel": allowedChannel}, true)
	// A same-socket reply fences native subscription setup before fanout.
	// 在扇出前，通过同一套接字的下一条应答确认原生订阅设置完成。
	checkReply(t, legacy, 3, "subscribe", map[string]any{"channel": "world:team-b:primary:general"}, false)
	checkReply(t, trade, 9, "publish", map[string]any{"channel": tradeFixtureTopic, "data": map[string]string{"from": "client"}}, false)
	for i, command := range []string{"history", "presence", "presence_stats"} {
		id := i + 10
		if err := trade.WriteJSON(map[string]any{"id": id, command: map[string]any{"channel": tradeFixtureTopic}}); err != nil {
			t.Fatal(err)
		}
		msg := readMessage(t, trade)
		if msg.ID != id || msg.Error == nil || msg.Error.Code != upstream.ErrorNotAvailable.Code {
			t.Fatalf("expected unsupported %s, got %+v", command, msg)
		}
	}
	if tradeChecks.Load() != 2 || worldChecks.Load() != 1 {
		t.Fatal("authority did not receive exactly one command per canonical route")
	}
	publishTrade := func(body string) {
		t.Helper()
		if err := a.PublishTrade(t.Context(), key, []byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	publishWorld := func(body string) {
		t.Helper()
		if err := a.Publish(t.Context(), worldKey(t, allowedChannel), []byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	publishTrade(`{"route":"trade","n":1}`)
	publishWorld(`{"route":"world","n":1}`)
	publishTrade(`{"route":"trade","n":2}`)
	publishWorld(`{"route":"world","n":2}`)
	checkPush(t, trade, tradeFixtureTopic, `{"route":"trade","n":1}`)
	checkPush(t, trade, tradeFixtureTopic, `{"route":"trade","n":2}`)
	checkPush(t, legacy, allowedChannel, `{"route":"world","n":1}`)
	checkPush(t, legacy, allowedChannel, `{"route":"world","n":2}`)
}

func TestTradeDisabledDoesNotFallBackToLegacyAuthority(t *testing.T) {
	var legacyCalls atomic.Int32
	a, endpoint := startFixture(t, Config{
		Authenticate: trustedFixture,
		AuthorizeSubscribe: func(context.Context, Subject, channel.WorldChannelKey) error {
			legacyCalls.Add(1)
			return nil
		},
	})
	conn := openFixture(t, endpoint)
	checkReply(t, conn, 1, "connect", map[string]any{"token": "team-a"}, true)
	checkReply(t, conn, 2, "subscribe", map[string]any{"channel": tradeFixtureTopic}, false)
	if legacyCalls.Load() != 0 {
		t.Fatal("Trade incorrectly consulted legacy authority")
	}
	key, err := parseTypedTopic(tradeFixtureTopic)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.PublishTrade(t.Context(), key, []byte(`{"body":"synthetic"}`)); err == nil {
		t.Fatal("disabled Trade accepted trusted publication")
	}
}
