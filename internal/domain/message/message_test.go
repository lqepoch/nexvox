package message

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestMessageID(t *testing.T) {
	tests := []struct {
		value string
		valid bool
	}{
		{"Chat-01_a", true},
		{strings.Repeat("X", MaxIDBytes), true},
		{strings.Repeat("x", MaxIDBytes+1), false},
		{"", false}, {" a", false}, {"a/b", false}, {"broker:5", false}, {"消息", false}, {"a\x00", false},
	}
	for _, tc := range tests {
		got, err := ParseID(tc.value)
		if tc.valid {
			if err != nil || got.String() != tc.value {
				t.Fatalf("ParseID(%q) = (%v, %v), want original value", tc.value, got, err)
			}
		} else if !errors.Is(err, ErrInvalidID) || got != (ID{}) {
			t.Fatalf("ParseID(%q) = (%v, %v), want zero and ErrInvalidID", tc.value, got, err)
		}
	}
}

func TestEnvelope(t *testing.T) {
	id, err := ParseID("Chat-01")
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 12, 0, 0, 0, 5, time.FixedZone("UTC+8", 8*60*60))
	body := "  preserved message\n"
	for _, tc := range []struct {
		name string
		id   ID
		at   time.Time
		want error
	}{
		{"accepted", id, at, nil},
		{"missing ID", ID{}, at, ErrInvalidID},
		{"missing acceptance time", id, time.Time{}, ErrInvalidAcceptanceTime},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NewEnvelope(tc.id, body, tc.at)
			if !errors.Is(err, tc.want) {
				t.Fatalf("NewEnvelope error = %v; want %v", err, tc.want)
			}
			if tc.want != nil {
				if got != (Envelope{}) {
					t.Fatal("invalid envelope returned a populated value")
				}
			} else if got.ID() != id || got.Body() != body || got.AcceptedAt() != at.UTC() {
				t.Fatal("envelope did not preserve accepted values")
			}
		})
	}
}

func TestReplyEnvelopeCarriesOnlyAnExactUntrustedReference(t *testing.T) {
	id, _ := ParseID("new-id")
	target, _ := ParseID("Old_ID")
	at := time.Now()
	e, err := NewReplyEnvelope(id, "reply text", at, target)
	if err != nil || e.ID() != id || !e.IsReply() || e.ReplyTarget() != target || e.Body() != "reply text" {
		t.Fatal("reply envelope did not preserve its immutable values")
	}
	plain, err := NewEnvelope(id, e.Body(), at)
	if err != nil || plain.IsReply() || plain.ReplyTarget() != (ID{}) {
		t.Fatal("ordinary messages must have no original reference")
	}
	for _, original := range []ID{{}, id} {
		if got, err := NewReplyEnvelope(id, "text", at, original); got != (Envelope{}) || !errors.Is(err, ErrInvalidReply) {
			t.Fatal("invalid original reference accepted")
		}
	}
}

func TestDelivery(t *testing.T) {
	type step struct {
		event   Milestone
		allowed bool
	}
	tests := []struct {
		name       string
		durable    bool
		initialize bool
		steps      []step
	}{
		{"uninitialized", false, false, []step{{Accepted, false}, {Published, false}}},
		{"durable", true, true, []step{{Read, false}, {Delivered, false}, {Published, false}, {Persisted, true}, {Published, true}, {Read, false}, {Published, true}, {Delivered, true}, {Read, true}, {Persisted, true}}},
		{"ephemeral", false, true, []step{{Persisted, false}, {Published, true}, {Persisted, false}, {Delivered, true}, {Read, true}, {Accepted, true}}},
		{"unknown", false, true, []step{{0, false}, {Read + 1, false}, {255, false}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var snapshot Delivery
			expected := map[Milestone]bool{}
			if tc.initialize {
				snapshot = StartDelivery(tc.durable)
				expected[Accepted] = true
			}
			check := func(got Delivery, event Milestone) {
				t.Helper()
				for _, m := range []Milestone{0, Accepted, Persisted, Published, Delivered, Read, Read + 1, 255} {
					if got.Has(m) != expected[m] {
						t.Fatalf("after event %d, Has(%d) = %t; want %t", event, m, got.Has(m), expected[m])
					}
				}
			}
			// Acceptance or broker publication must not synthesize downstream evidence.
			// 接收消息或确认发布时，不得凭空生成后续投递凭证。
			check(snapshot, 0)
			for _, s := range tc.steps {
				next, err := snapshot.Record(s.event)
				check(snapshot, s.event)
				if s.allowed {
					if err != nil {
						t.Fatalf("Record(%d) = %v; want success", s.event, err)
					}
					expected[s.event] = true
				} else if !errors.Is(err, ErrInvalidTransition) || next != snapshot {
					t.Fatalf("Record(%d) = (%v, %v); want unchanged snapshot and error", s.event, next, err)
				}
				check(next, s.event)
				snapshot = next
			}
		})
	}
}
