package publication

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/message"
)

func envelope(t *testing.T, id, body string, at time.Time) message.Envelope {
	t.Helper()
	value, err := message.ParseID(id)
	if err != nil {
		t.Fatal(err)
	}
	e, err := message.NewEnvelope(value, body, at)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestEncodingBoundariesRejectUnportableBodies(t *testing.T) {
	at := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	empty, err := Encode(envelope(t, "id", "", at))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := Encode(envelope(t, "id", strings.Repeat("x", MaxBytes-len(empty)), at))
	if err != nil || len(payload) != MaxBytes {
		t.Fatalf("exact limit = %d, %v", len(payload), err)
	}
	for _, body := range []string{
		strings.Repeat("x", MaxBytes-len(empty)+1),
		strings.Repeat("<", MaxBytes/6),
		strings.Repeat("\x00", MaxBytes/6),
		string([]byte{0xff}),
		strings.Repeat("x", MaxBytes+1),
	} {
		if _, err := Encode(envelope(t, "id", body, at)); !errors.Is(err, ErrPayload) {
			t.Fatalf("nonportable payload of size %d accepted", len(body))
		}
	}
	if _, err := Encode(envelope(t, "id", "body", time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC))); !errors.Is(err, ErrPayload) {
		t.Fatal("invalid JSON time accepted")
	}
	if _, err := Encode(message.Envelope{}); !errors.Is(err, ErrPayload) {
		t.Fatal("zero envelope accepted")
	}

}

func TestPublicationRetainsExactWireJSON(t *testing.T) {
	at := time.Date(2026, 12, 11, 8, 4, 5, 123, time.FixedZone("fixture", 8*60*60))
	got, err := Encode(envelope(t, "Case_ID", "<&>\"\n世界\u2028", at))
	const want = `{"message_id":"Case_ID","body":"\u003c\u0026\u003e\"\n世界\u2028","accepted_at":"2026-12-11T00:04:05.000000123Z"}`
	if err != nil || string(got) != want {
		t.Fatalf("wire JSON changed: %s, %v", got, err)
	}
}

func TestReplyPublicationMarksKindWithoutReleasingOriginal(t *testing.T) {
	at := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	id, _ := message.ParseID("reply-id")
	target, _ := message.ParseID("original-not-shared")
	e, err := message.NewReplyEnvelope(id, "new message", at, target)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Encode(e)
	const want = `{"message_id":"reply-id","body":"new message","accepted_at":"2026-12-11T00:00:00Z","reply":true}`
	if err != nil || string(got) != want {
		t.Fatalf("unexpected shared reply frame: %s, %v", got, err)
	}
	maxBody := strings.Repeat("x", MaxBytes-len(got)+len(e.Body()))
	bounded, _ := message.NewReplyEnvelope(id, maxBody, at, target)
	if wire, err := Encode(bounded); err != nil || len(wire) != MaxBytes {
		t.Fatalf("reply at exact wire limit rejected: %d, %v", len(wire), err)
	}
	over, _ := message.NewReplyEnvelope(id, maxBody+"x", at, target)
	if _, err := Encode(over); !errors.Is(err, ErrPayload) {
		t.Fatal("reply wire limit not applied after serialization")
	}
}
