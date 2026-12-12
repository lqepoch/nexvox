package centrifuge

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestOperationBudgetConcurrentRefillAndIsolation(t *testing.T) {
	cfg := &OperationBudgetConfig{
		Subscribe:    OperationLimit{Rate: 4, Interval: time.Second},
		TradeHistory: OperationLimit{Rate: 1, Interval: time.Second},
	}
	first, second := newConnectionOperationBudget(cfg), newConnectionOperationBudget(cfg)
	now := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	var count atomic.Int64
	var wait sync.WaitGroup
	for range 20 {
		wait.Go(func() {
			if first.subscribe.take(clock) {
				count.Add(1)
			}
		})
	}
	wait.Wait()
	if count.Load() != 4 || !first.history.take(clock) || first.history.take(clock) || !second.subscribe.take(clock) {
		t.Fatal("concurrent burst or independent bucket/connection not preserved")
	}
	now = now.Add(250*time.Millisecond - time.Nanosecond)
	if first.subscribe.take(clock) {
		t.Fatal("refill admitted one nanosecond too soon")
	}
	now = now.Add(-time.Second)
	if first.subscribe.take(clock) {
		t.Fatal("clock regression did not fail closed")
	}
	now = now.Add(time.Second + time.Nanosecond)
	if !first.subscribe.take(clock) || first.subscribe.take(clock) {
		t.Fatal("continuous fractional refill did not admit exactly one operation")
	}
	now = now.Add(time.Hour)
	for range 4 {
		if !first.subscribe.take(clock) {
			t.Fatal("idle bucket did not refill to its bounded burst")
		}
	}
	if first.subscribe.take(clock) {
		t.Fatal("idle bucket exceeded its hard burst")
	}
	var disabled *operationBucket
	if !disabled.take(func() time.Time { t.Fatal("disabled quota read clock"); return time.Time{} }) ||
		newConnectionOperationBudget(nil) != nil {
		t.Fatal("disabled limits added runtime state")
	}
}
