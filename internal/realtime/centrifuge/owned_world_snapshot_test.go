package centrifuge

import (
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/durablehistory"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

func TestOwnedSnapshotCannotStageAnIncompleteOrExpandedWindow(t *testing.T) {
	through := time.Unix(1_800_000_000, 0)
	id, _ := message.ParseID("owned-message")
	valid, _ := message.NewEnvelope(id, "exact owned body", through)
	late, _ := message.NewEnvelope(id, "unverifiable late body", through.Add(time.Nanosecond))
	for _, tc := range []struct {
		name string
		page durablehistory.Page
		want bool
	}{
		{"empty complete", durablehistory.Page{}, true},
		{"complete inclusive", durablehistory.Page{Messages: []message.Envelope{valid}}, true},
		{"partial page", durablehistory.Page{Messages: []message.Envelope{valid}, Next: history.Anchor{AcceptedAt: through, ID: id}}, false},
		{"duplicate message", durablehistory.Page{Messages: []message.Envelope{valid, valid}}, false},
		{"expanded time window", durablehistory.Page{Messages: []message.Envelope{late}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := completeOwnedSnapshotPage(tc.page, through); got != tc.want {
				t.Fatalf("complete = %v, wanted %v", got, tc.want)
			}
		})
	}
}
