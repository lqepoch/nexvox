package publication

import (
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func TestVersionTwoProjectionExactBytesAndCap(t *testing.T) {
	tenant, te := channel.ParseTenantID("tenant-a")
	world, we := channel.ParseWorldID("world-a")
	id, ie := channel.ParseChannelID("room")
	scope, ok := channel.NewWorldScope(tenant, world)
	mid, me := message.ParseID("Case_ID")
	if te != nil || we != nil || ie != nil || me != nil || !ok {
		t.Fatal("invalid version two test fixture")
	}
	at := time.Date(2026, 12, 11, 8, 4, 5, 123, time.FixedZone("fixture", 8*3600))
	env := func(body string) message.Envelope {
		t.Helper()
		out, err := message.NewEnvelope(mid, body, at)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	for _, tc := range []struct {
		name, prefix string
		kind, wrong  channel.ChannelKind
		encode       func(channel.RoutingKey, string, message.Envelope) ([]byte, error)
	}{
		{"trade", `{"protocol_version":2,"message_type":"player_chat","sender_kind":"player","sender_id":"sender","tenant_id":"tenant-a","world_id":"world-a","channel_kind":"trade",`, channel.KindTrade, channel.KindSystem, EncodeTradePlayerV2},
		{"system", `{"protocol_version":2,"message_type":"system_announcement","sender_kind":"service","sender_id":"sender","tenant_id":"tenant-a","world_id":"world-a","channel_kind":"system",`, channel.KindSystem, channel.KindTrade, EncodeSystemAnnouncementV2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			route, _ := channel.NewRoutingKey(tc.kind, scope, id)
			wrong, _ := channel.NewRoutingKey(tc.wrong, scope, id)
			const suffix = `"channel_id":"room","message_id":"Case_ID","body":"\u003c\u0026\u003e\"\n世界\u2028","accepted_at":"2026-12-11T00:04:05.000000123Z"}`
			out, err := tc.encode(route, "sender", env("<&>\"\n世界\u2028"))
			if err != nil || string(out) != tc.prefix+suffix {
				t.Fatalf("v2 wire bytes changed: %q, %v", out, err)
			}
			if out, err := tc.encode(wrong, "sender", env("ignored")); out != nil || err != ErrPayload {
				t.Fatal("cross-kind projection accepted")
			}
			if out, err := tc.encode(route, "not an ID", env("ignored")); out != nil || err != ErrPayload {
				t.Fatal("invalid sender projection accepted")
			}
			empty, err := tc.encode(route, "sender", env(""))
			if err != nil {
				t.Fatal(err)
			}
			// Force expansion to exercise the encoded size rather than raw length.
			// 使用会扩展的内容来验证编码后的长度限制，而非原始长度。
			remaining := MaxBytes - len(empty)
			exact := strings.Repeat("<", remaining/6) + strings.Repeat("a", remaining%6)
			if got, err := tc.encode(route, "sender", env(exact)); len(got) != MaxBytes || err != nil {
				t.Fatalf("exact v2 limit: %d, %v", len(got), err)
			}
			if got, err := tc.encode(route, "sender", env(exact+"a")); got != nil || err != ErrPayload {
				t.Fatal("oversize escaped v2 projection accepted")
			}
		})
	}
}
