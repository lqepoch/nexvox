package main

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func TestWarmupBoundsAndIgnoresOnlyExactPriorMarkers(t *testing.T) {
	state, err := newWarmupState(2, 3)
	if err != nil {
		t.Fatal(err)
	}
	rooms := []roomPlan{{peers: 2}, {peers: 1}}
	var first, missing, second sync.Once
	var sent [2]int
	report, err := state.await(t.Context(), rooms, nil, func(_ context.Context, room int, p publication) error {
		sent[room]++
		if room == 0 {
			if !state.mark(room, p, &first) || !state.mark(room, p, &first) {
				t.Fatal("valid warmup not recognized")
			}
			return nil
		}
		if !state.mark(room, p, &second) {
			t.Fatal("valid warmup not recognized")
		}
		return nil
	})
	if !errors.Is(err, errWarmupIncomplete) || report.Witnessed != 2 || report.Publishes != warmupAttempts+1 ||
		sent != [2]int{warmupAttempts, 1} || report.ElapsedMS <= 0 {
		t.Fatalf("incorrect controlled loss/report: %+v sends=%v err=%v", report, sent, err)
	}
	old := publication{Room: 0, Warmup: state.key, Attempt: 1}
	if !state.mark(0, old, &first) || state.seen.Load() != 2 {
		t.Fatal("prior exact warmup was not ignored as duplicate")
	}
	invalid := []publication{
		{Room: 1, Warmup: state.key, Attempt: 1},
		{Room: 0, Warmup: "wrong-run", Attempt: 1},
		{Room: 0, Warmup: state.key, Attempt: warmupAttempts + 1},
		{Room: 0, Warmup: state.key, Attempt: 1, Sent: 1},
		{Room: 0, Warmup: state.key, Attempt: 1, End: true},
	}
	for _, p := range invalid {
		if state.mark(0, p, &missing) {
			t.Fatalf("invalid frame acknowledged: %+v", p)
		}
	}
	if state.seen.Load() != 2 {
		t.Fatal("invalid frames inflated readiness")
	}
}
