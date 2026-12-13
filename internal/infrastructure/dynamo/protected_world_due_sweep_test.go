package dynamo

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/message"
)

func TestOwnedDueSweepDoesNotStarveAnotherLane(t *testing.T) {
	const totalHeld = 1000
	ready, _ := message.ParseID("owned-ready")
	held, _ := message.ParseID("owned-held")
	var queued ownedDueSweep
	var cursor, count, attempts, readyAt int
	var firstCutoff time.Time
	now := time.Now()
	read := func(_ context.Context, lane uint8, cutoff time.Time, epoch uint64, resume *dueCheckpoint) (protectedWorldDuePage, error) {
		if epoch != 4 {
			t.Fatal("due sweep did not preserve its exact owner epoch")
		}
		if lane == maxDueShards-1 && readyAt == 0 {
			return protectedWorldDuePage{wakes: []ProtectedWorldWake{{MessageID: ready}}}, nil
		}
		if lane != 0 || cursor == totalHeld {
			return protectedWorldDuePage{}, nil
		}
		if cursor == 0 {
			firstCutoff = cutoff
			if resume != nil {
				t.Fatal("fresh lane started at an unknown continuation")
			}
		} else if cutoff != firstCutoff || resume == nil || resume.after != strconv.Itoa(cursor) {
			t.Fatal("a buffered held lane lost its fixed cutoff or exact cursor")
		}
		n := min(duePageLimit, totalHeld-cursor)
		page := protectedWorldDuePage{}
		for range n {
			page.wakes = append(page.wakes, ProtectedWorldWake{MessageID: held})
		}
		cursor += n
		if cursor < totalHeld {
			page.next = &dueCheckpoint{after: strconv.Itoa(cursor)}
		}
		return page, nil
	}
	for turn := 1; count < totalHeld || readyAt == 0; turn++ {
		if turn > totalHeld*maxDueShards {
			t.Fatal("one or more candidates starved")
		}
		seen := attempts
		err := queued.turn(t.Context(), now.Add(time.Duration(turn)*ownedDueInterval), 4, read,
			func(_ context.Context, wake ProtectedWorldWake) error {
				attempts++
				if wake.MessageID == ready {
					readyAt = turn
				} else if wake.MessageID == held {
					count++
				} else {
					t.Fatal("unknown wake reached the dispatcher")
				}
				return nil
			})
		if err != nil || attempts-seen > 1 {
			t.Fatal("owned due sweep exceeded its global turn budget", err)
		}
	}
	if readyAt != maxDueShards || attempts != totalHeld+1 {
		t.Fatalf("ready lane delivered at turn %d across %d attempts", readyAt, attempts)
	}
}
