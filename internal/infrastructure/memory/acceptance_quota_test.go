package memory

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestAcceptanceQuotaAtomicReplayAndClock(t *testing.T) {
	k := route(t, "tenant", "world", "room")
	now := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	const window = 5 * time.Second
	quota := &AcceptanceQuota{Route: k, Actor: "alice", MaxMessages: 1, Window: window}
	r, err := NewRepository(Config{MaxRecords: 20, MaxAttempts: 2, Now: func() time.Time { return now }, AcceptanceQuota: quota})
	if err != nil {
		t.Fatal(err)
	}
	quota.MaxMessages = 10
	type outcome struct {
		key string
		err error
	}
	results := make(chan outcome, 8)
	var pending sync.WaitGroup
	for i := range 8 {
		key := fmt.Sprintf("key%d", i)
		e := envelope(t, key, "same body", now)
		pending.Go(func() {
			_, err := r.Append(t.Context(), k, "alice", key, e)
			results <- outcome{key, err}
		})
	}
	pending.Wait()
	close(results)
	var winner string
	for got := range results {
		if got.err == nil {
			if winner != "" {
				t.Fatal("atomic quota admitted two distinct operations")
			}
			winner = got.key
			continue
		}
		var limit acceptanceLimited
		if !errors.As(got.err, &limit) || limit.remaining != window {
			t.Fatal("unexpected competing acceptance result")
		}
	}
	if winner == "" || len(r.byID) != 1 || len(r.byRequest) != 1 || r.quotaUsed != 1 {
		t.Fatal("incorrect accepted/reserved count")
	}
	next := envelope(t, "new-id", "same body", now)
	if out, err := r.Append(t.Context(), k, "alice", winner, next); err != nil || out.Envelope.ID().String() != winner {
		t.Fatal("matching replay did not return the original receipt at capacity")
	}
	if _, err := r.Append(t.Context(), k, "alice", winner, envelope(t, "changed-id", "changed", now)); !errors.Is(err, ErrConflict) {
		t.Fatal("quota masked same-key conflict")
	}
	other := route(t, "tenant", "world", "other")
	if _, err := r.Append(t.Context(), other, "alice", "other-key", envelope(t, "other-id", "other", now)); err != nil {
		t.Fatal("quota leaked into another route")
	}
	now = now.Add(window - time.Nanosecond)
	var limit acceptanceLimited
	if _, err := r.Append(t.Context(), k, "alice", "new-key", next); !errors.As(err, &limit) || limit.remaining != time.Nanosecond {
		t.Fatal("last instant of fixed window was not fenced")
	}
	now = now.Add(-time.Second)
	if _, err := r.Append(t.Context(), k, "alice", "new-key", next); !errors.Is(err, ErrInvalid) {
		t.Fatal("regressing clock did not fail closed")
	}
	now = now.Add(time.Second + time.Nanosecond)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := r.Append(canceled, k, "alice", "new-key", next); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled write was not rejected")
	}
	if _, err := r.Append(t.Context(), k, "alice", "new-key", next); err != nil || r.quotaStart != now || r.quotaUsed != 1 {
		t.Fatal("first new acceptance at the exact boundary failed")
	}
}

func TestAcceptanceQuotaUncommittableDoesNotCharge(t *testing.T) {
	k := route(t, "tenant", "world", "room")
	now := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	r, err := NewRepository(Config{MaxRecords: 1, MaxAttempts: 2, Now: func() time.Time { return now },
		AcceptanceQuota: &AcceptanceQuota{Route: k, Actor: "alice", MaxMessages: 1, Window: time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	occupied := envelope(t, "existing", "body", now)
	if _, err := r.Append(t.Context(), k, "bob", "existing", occupied); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Append(t.Context(), k, "alice", "collision", occupied); !errors.Is(err, ErrConflict) {
		t.Fatal("missing identifier conflict")
	}
	if _, err := r.Append(t.Context(), k, "alice", "fresh", envelope(t, "new", "body", now)); !errors.Is(err, ErrFull) {
		t.Fatal("storage capacity guard changed")
	}
	if r.quotaUsed != 0 || !r.quotaSeen.IsZero() || !r.quotaStart.IsZero() {
		t.Fatal("uncommitted request consumed quota")
	}
}
