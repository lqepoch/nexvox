package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestProfileExactPlan(t *testing.T) {
	rooms, publishes, deliveries, err := prepare(profile{connections: 11, rooms: 3, rate: 10, duration: time.Second, parallel: 8})
	if err != nil {
		t.Fatal(err)
	}
	if publishes != 10 || deliveries != 37 || len(rooms) != 3 ||
		rooms[0].peers != 4 || rooms[1].peers != 4 || rooms[2].peers != 3 ||
		rooms[0].sends != 4 || rooms[1].sends != 3 || rooms[2].sends != 3 {
		t.Fatalf("incorrect exact plan: sends=%d deliveries=%d rooms=%+v", publishes, deliveries, rooms)
	}
	for _, p := range []profile{
		{connections: maxConnections + 1, rooms: 1, rate: 2, duration: time.Second, parallel: 1},
		{connections: 10, rooms: 10, rate: 1, duration: time.Second, parallel: 1},
		{connections: 10_000, rooms: 1, rate: 100, duration: time.Second, parallel: 1},
		{connections: 10, rooms: 2, rate: 100, duration: time.Minute, parallel: 1},
	} {
		if _, _, _, err := prepare(p); err == nil {
			t.Errorf("out-of-bounds profile accepted: %+v", p)
		}
	}
}

func TestMeasureLoopbackSDK(t *testing.T) {
	report, err := measure(t.Context(), profile{connections: 24, rooms: 3, rate: 12, duration: time.Second, parallel: 6})
	if err != nil {
		t.Fatal(err)
	}
	if report.Requested != 24 || report.Established != 24 || report.PeersCompleted != 24 ||
		report.SuccessfulPublishes != 12 || report.ExpectedDeliveries != 96 || report.ObservedDeliveries != 96 ||
		report.Missing != 0 || report.Duplicate != 0 || report.Foreign != 0 || report.ClientErrors != 0 {
		t.Fatalf("unexpected reconciliation report: %+v", report)
	}
	if report.Warmup == nil || report.Warmup.Witnessed != 24 || report.Warmup.Publishes < 3 ||
		report.PublishCallMS == nil || report.PublishCallMS.Samples != 12 {
		t.Fatalf("warmup not separately witnessed/accounted: %+v", report)
	}
	if report.PublishStartToCallbackMS.P50 <= 0 || report.ScheduledToCallbackMS.P99 < report.PublishStartToCallbackMS.P99 ||
		report.DeliveryWindowMS <= 0 || report.DeliveryPerSecond <= 0 {
		t.Fatalf("unexpected timing: %+v", report)
	}
}

func TestMeasureCanceledBeforeListening(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	result, err := measure(ctx, profile{connections: 4, rooms: 1, rate: 2, duration: time.Second, parallel: 2})
	if !errors.Is(err, context.Canceled) || result.Established != 0 {
		t.Fatalf("unexpected cancellation: %+v, %v", result, err)
	}
}
