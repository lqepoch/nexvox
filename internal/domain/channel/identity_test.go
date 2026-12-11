package channel

import (
	"errors"
	"strings"
	"testing"
)

func TestParseIDs(t *testing.T) {
	// Each ID type accepts the same byte grammar and preserves its spelling.
	// 每种标识类型均使用相同的字节格式，并保留原始写法。
	parsers := []struct {
		name string
		run  func(string) (string, error)
	}{
		{"tenant", func(s string) (string, error) { v, err := ParseTenantID(s); return v.String(), err }},
		{"world", func(s string) (string, error) { v, err := ParseWorldID(s); return v.String(), err }},
		{"channel", func(s string) (string, error) { v, err := ParseChannelID(s); return v.String(), err }},
	}
	cases := []struct {
		name string
		raw  string
		ok   bool
	}{
		{"one-byte", "a", true},
		{"mixed-case", "Foo-09_world", true},
		{"length-limit", strings.Repeat("a", MaxIDBytes), true},
		{"too-long", strings.Repeat("a", MaxIDBytes+1), false},
		{"empty", "", false},
		{"no-trim-left", " private", false},
		{"no-trim-right", "private ", false},
		{"line-break", "private\n", false},
		{"slash", "a/b", false},
		{"colon", "a:b", false},
		{"dot", "a.b", false},
		{"percent", "a%20b", false},
		{"unicode", "世界", false},
		{"invalid-utf8", "a\xff", false},
		{"nul", "a\x00", false},
	}
	for _, parser := range parsers {
		for _, tc := range cases {
			t.Run(parser.name+"/"+tc.name, func(t *testing.T) {
				got, err := parser.run(tc.raw)
				if tc.ok {
					if err != nil || got != tc.raw {
						t.Fatalf("parse %q = (%q, %v), want unchanged input", tc.raw, got, err)
					}
					return
				}
				if !errors.Is(err, ErrInvalidID) || got != "" {
					t.Fatalf("invalid input: got (%q, %v), want empty ID and ErrInvalidID", got, err)
				}
				if tc.raw != "" && strings.Contains(err.Error(), tc.raw) {
					t.Fatalf("validation error echoed the rejected input")
				}
			})
		}
	}
}

func TestWorldChannelKey(t *testing.T) {
	// An equal visible channel name must never equal a key from a different scope.
	// 即使频道显示名相同，不同作用域的标识键也不得相等。
	tenantA, _ := ParseTenantID("Tenant-A")
	tenantB, _ := ParseTenantID("Tenant-B")
	worldA, _ := ParseWorldID("World-A")
	worldB, _ := ParseWorldID("World-B")
	chat, _ := ParseChannelID("Chat")
	chatLower, _ := ParseChannelID("chat")
	base, err := NewWorldChannelKey(tenantA, worldA, chat)
	if err != nil || !base.Valid() || base.Tenant() != tenantA || base.World() != worldA || base.Channel() != chat {
		t.Fatalf("valid key did not preserve its tuple: %v", err)
	}

	cases := []struct {
		name   string
		tenant TenantID
		world  WorldID
		id     ChannelID
		valid  bool
		equal  bool
	}{
		{"same", tenantA, worldA, chat, true, true},
		{"different-tenant", tenantB, worldA, chat, true, false},
		{"different-world", tenantA, worldB, chat, true, false},
		{"different-case", tenantA, worldA, chatLower, true, false},
		{"zero-tenant", TenantID{}, worldA, chat, false, false},
		{"zero-world", tenantA, WorldID{}, chat, false, false},
		{"zero-channel", tenantA, worldA, ChannelID{}, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NewWorldChannelKey(tc.tenant, tc.world, tc.id)
			if tc.valid {
				if err != nil || !got.Valid() || (got == base) != tc.equal {
					t.Fatalf("got (%+v, %v), want valid key, equal to base: %t", got, err, tc.equal)
				}
				return
			}
			if !errors.Is(err, ErrInvalidID) || got.Valid() || got != (WorldChannelKey{}) {
				t.Fatalf("got (%+v, %v), want invalid zero key and ErrInvalidID", got, err)
			}
		})
	}
}
