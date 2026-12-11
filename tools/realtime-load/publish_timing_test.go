package main

import (
	"encoding/json"
	"testing"
	"time"
)

func TestPublishTimingReportsOnlyMeasuredSamples(t *testing.T) {
	if summarizePublishTiming(nil) != nil {
		t.Fatal("unmeasured timings must be absent")
	}
	got := summarizePublishTiming([]time.Duration{4 * time.Millisecond, time.Millisecond, 3 * time.Millisecond, 2 * time.Millisecond})
	if got == nil || got.Samples != 4 || got.latencyReport != (latencyReport{P50: 2, P95: 4, P99: 4, Max: 4}) {
		t.Fatalf("incorrect successful-publish summary: %+v", got)
	}
	wire, err := json.Marshal(got)
	if err != nil || string(wire) != `{"samples":4,"p50":2,"p95":4,"p99":4,"max":4}` {
		t.Fatalf("wire metric = %s, %v", wire, err)
	}
}
