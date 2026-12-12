package memory

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func fixture(t *testing.T, records, attempts int) (*Repository, *time.Time) {
	t.Helper()
	now := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	repo, err := NewRepository(Config{MaxRecords: records, MaxAttempts: attempts, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	return repo, &now
}

func route(t *testing.T, tenant, world, name string) channel.WorldChannelKey {
	t.Helper()
	a, _ := channel.ParseTenantID(tenant)
	b, _ := channel.ParseWorldID(world)
	c, _ := channel.ParseChannelID(name)
	result, err := channel.NewWorldChannelKey(a, b, c)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func envelope(t *testing.T, id, body string, timestamp time.Time) message.Envelope {
	t.Helper()
	key, err := message.ParseID(id)
	if err != nil {
		t.Fatal(err)
	}
	result, err := message.NewEnvelope(key, body, timestamp)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func mustAppend(t *testing.T, r *Repository, scope channel.WorldChannelKey, actor, request string, e message.Envelope) AppendResult {
	t.Helper()
	got, err := r.Append(t.Context(), scope, actor, request, e)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func claims(t *testing.T, r *Repository, scope channel.WorldChannelKey, owner string, max int) []Claim {
	t.Helper()
	got, err := r.ClaimDue(t.Context(), scope.Tenant(), owner, max, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func oneClaim(t *testing.T, r *Repository, scope channel.WorldChannelKey, owner string) Claim {
	t.Helper()
	got := claims(t, r, scope, owner, 1)
	if len(got) != 1 {
		t.Fatalf("claims count = %d, want 1", len(got))
	}
	return got[0]
}

func wantError(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("err = %v, want %v", err, want)
	}
}

func TestAtomicAppendIdempotencyAndTenantIsolation(t *testing.T) {
	r, now := fixture(t, 3, 2)
	a := route(t, "tenant-a", "world-ab", "c")
	b := route(t, "tenant-b", "world-ab", "c")
	otherRoute := route(t, "tenant-a", "world-a", "bc")
	first := envelope(t, "m1", "body", *now)
	second := envelope(t, "m2", "body", now.Add(time.Hour))
	inserted := mustAppend(t, r, a, "actor", "request", first)
	if inserted.Route != a || inserted.Envelope != first {
		t.Fatal("missing queued message")
	}
	if got := mustAppend(t, r, a, "actor", "request", second); got != inserted {
		t.Fatal("replay returned newly generated envelope")
	}
	for _, tc := range []struct {
		scope     channel.WorldChannelKey
		actor, id string
		data      message.Envelope
	}{
		{a, "actor", "request", envelope(t, "m3", "changed", *now)},
		{otherRoute, "actor", "request", second},
		{a, "actor", "different", first},
	} {
		_, err := r.Append(t.Context(), tc.scope, tc.actor, tc.id, tc.data)
		wantError(t, err, ErrConflict)
	}
	if _, found, err := r.Lookup(t.Context(), b.Tenant(), first.ID()); err != nil || found {
		t.Fatalf("cross-tenant lookup = %t, %v", found, err)
	}
	if _, found, err := r.Lookup(t.Context(), a.Tenant(), second.ID()); err != nil || found {
		t.Fatalf("uncommitted replay/conflict message visible = %t, %v", found, err)
	}
	mustAppend(t, r, b, "actor", "request", first)
	mustAppend(t, r, a, "actor2", "request", second)
	_, err := r.Append(t.Context(), a, "actor", "full", envelope(t, "m3", "body", *now))
	wantError(t, err, ErrFull)
	mustAppend(t, r, a, "actor", "request", first)
	got := claims(t, r, a, "worker", maxBatch)
	if len(got) != 2 || got[0].Entry.Envelope != first || got[1].Entry.Envelope != second {
		t.Fatalf("tenant-a claims not bounded to committed insertion order: %d", len(got))
	}
	if c := oneClaim(t, r, b, "worker"); c.Entry.Route != b {
		t.Fatal("remapped tenant in lease")
	}
}

func TestLeaseFencesRetryAndPublish(t *testing.T) {
	r, now := fixture(t, 4, 3)
	freshRepo, _ := fixture(t, 4, 3)
	a := route(t, "a", "w", "c")
	e := envelope(t, "m", "hello", *now)
	mustAppend(t, r, a, "actor", "request", e)
	mustAppend(t, freshRepo, a, "actor", "request", e)
	first := oneClaim(t, r, a, "same-worker")
	oneClaim(t, freshRepo, a, "same-worker")
	wantError(t, freshRepo.Acknowledge(t.Context(), first), ErrLeaseLost)
	if got := claims(t, r, a, "other", 1); len(got) != 0 {
		t.Fatal("duplicate live lease")
	}
	*now = now.Add(time.Second)
	wantError(t, r.Acknowledge(t.Context(), first), ErrLeaseLost)
	*now = now.Add(-time.Second)
	wantError(t, r.Acknowledge(t.Context(), first), ErrLeaseLost)
	second := oneClaim(t, r, a, "same-worker")
	wantError(t, r.Retry(t.Context(), first, time.Second), ErrLeaseLost)
	if second.Entry.Attempts != 2 {
		t.Fatal("lease generation did not advance")
	}
	wantError(t, r.Retry(t.Context(), second, 0), ErrInvalid)
	wantError(t, r.Retry(t.Context(), second, time.Second), nil)
	wantError(t, r.Retry(t.Context(), second, time.Second), ErrLeaseLost)
	if got := claims(t, r, a, "same-worker", 1); len(got) != 0 {
		t.Fatal("retry released before its due time")
	}
	*now = now.Add(2 * time.Second)
	third := oneClaim(t, r, a, "other")
	// The publication snapshot is not the authoritative fencing token.
	// 发布快照不是有权改变记录的租约凭证。
	third.Entry = Entry{}
	wantError(t, r.Acknowledge(t.Context(), third), nil)
	*now = now.Add(time.Hour)
	wantError(t, r.Acknowledge(t.Context(), third), nil)
	wantError(t, r.Retry(t.Context(), third, time.Second), ErrLeaseLost)
	wantError(t, r.Acknowledge(t.Context(), second), ErrLeaseLost)
	got, ok, err := r.Lookup(t.Context(), a.Tenant(), e.ID())
	if err != nil || !ok || got.State != Published || got.Attempts != 3 {
		t.Fatalf("publication result = %+v, %t, %v", got, ok, err)
	}
	if got := claims(t, r, a, "other", 1); len(got) != 0 {
		t.Fatal("published message was leased again")
	}
	if replay := mustAppend(t, r, a, "actor", "request", envelope(t, "different-id", "hello", *now)); replay != (AppendResult{Route: a, Envelope: e}) {
		t.Fatal("publication changed the original append receipt")
	}
}

func TestExhaustionAndValidation(t *testing.T) {
	r, now := fixture(t, 4, 1)
	a := route(t, "a", "w", "c")
	first := envelope(t, "m1", "one", *now)
	second := envelope(t, "m2", "two", *now)
	for _, cfg := range []Config{{}, {MaxRecords: 1, MaxAttempts: 1}, {MaxRecords: maxRecords + 1, MaxAttempts: 1, Now: time.Now}, {MaxRecords: 1, MaxAttempts: maxAttempts + 1, Now: time.Now}} {
		_, err := NewRepository(cfg)
		wantError(t, err, ErrInvalid)
	}
	_, err := r.Append(t.Context(), channel.WorldChannelKey{}, "actor", "request", first)
	wantError(t, err, ErrInvalid)
	_, err = r.Append(t.Context(), a, "bad actor", "request", first)
	wantError(t, err, ErrInvalid)
	_, err = r.Append(t.Context(), a, "actor", "", first)
	wantError(t, err, ErrInvalid)
	_, err = r.Append(t.Context(), a, "actor", "request", message.Envelope{})
	wantError(t, err, ErrInvalid)
	_, err = r.Append(t.Context(), a, "actor", "request", envelope(t, "large", strings.Repeat("x", maxBodyBytes+1), *now))
	wantError(t, err, ErrInvalid)
	_, err = r.ClaimDue(t.Context(), a.Tenant(), "worker", maxBatch+1, time.Second)
	wantError(t, err, ErrInvalid)
	_, err = r.ClaimDue(t.Context(), a.Tenant(), "worker", 1, 0)
	wantError(t, err, ErrInvalid)
	_, err = r.ClaimDue(t.Context(), a.Tenant(), "worker", 1, maxLease+time.Second)
	wantError(t, err, ErrInvalid)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = r.Append(ctx, a, "actor", "request-1", first)
	wantError(t, err, context.Canceled)
	_, _, err = r.Lookup(ctx, a.Tenant(), first.ID())
	wantError(t, err, context.Canceled)
	_, err = r.ClaimDue(ctx, a.Tenant(), "worker", 1, time.Second)
	wantError(t, err, context.Canceled)
	wantError(t, r.Acknowledge(ctx, Claim{}), context.Canceled)
	wantError(t, r.Acknowledge(t.Context(), Claim{}), ErrLeaseLost)
	mustAppend(t, r, a, "actor", "request-1", first)
	mustAppend(t, r, a, "actor", "request-2", second)
	firstClaim := oneClaim(t, r, a, "owner")
	wantError(t, r.Retry(t.Context(), firstClaim, maxRetryDelay+time.Second), ErrInvalid)
	wantError(t, r.Retry(t.Context(), firstClaim, maxRetryDelay), nil)
	oneClaim(t, r, a, "owner")
	*now = now.Add(time.Second)
	if got := claims(t, r, a, "owner", 1); len(got) != 0 {
		t.Fatal("exhausted jobs were reclaimed")
	}
	for _, e := range []message.Envelope{first, second} {
		got, ok, err := r.Lookup(t.Context(), a.Tenant(), e.ID())
		if err != nil || !ok || got.State != Exhausted {
			t.Fatalf("exhausted record = %+v, %t, %v", got, ok, err)
		}
	}
	*now = time.Time{}
	_, err = r.ClaimDue(t.Context(), a.Tenant(), "owner", 1, time.Second)
	wantError(t, err, ErrInvalid)
}

func TestConcurrentReplayAndExclusiveLease(t *testing.T) {
	const count = 32
	r, now := fixture(t, count, 3)
	a := route(t, "a", "w", "c")
	var wg sync.WaitGroup
	appended := make(chan AppendResult, count)
	for i := range count {
		e := envelope(t, fmt.Sprintf("m-%d", i), "one payload", *now)
		wg.Go(func() {
			got, err := r.Append(t.Context(), a, "actor", "one-key", e)
			if err != nil {
				t.Error(err)
				return
			}
			appended <- got
		})
	}
	wg.Wait()
	close(appended)
	var winner message.ID
	for got := range appended {
		if winner.String() == "" {
			winner = got.Envelope.ID()
		}
		if got.Envelope.ID() != winner {
			t.Fatal("replay produced more than one message")
		}
	}
	leased := make(chan Claim, count)
	for i := range count {
		wg.Go(func() {
			got, err := r.ClaimDue(t.Context(), a.Tenant(), fmt.Sprintf("worker-%d", i), 1, time.Second)
			if err != nil {
				t.Error(err)
				return
			}
			if len(got) == 1 {
				leased <- got[0]
			}
		})
	}
	wg.Wait()
	close(leased)
	if len(leased) != 1 {
		t.Fatalf("leased %d copies, want 1", len(leased))
	}
	c := <-leased
	if c.Entry.Envelope.ID() != winner {
		t.Fatal("claimed ID differs from committed ID")
	}
}

func TestAppendRejectsNonPortableMessageWithoutConsumingKeyOrCapacity(t *testing.T) {
	r, now := fixture(t, 1, 1)
	channel := route(t, "tenant", "world", "general")
	for _, e := range []message.Envelope{
		envelope(t, "id", "\xff", *now),
		envelope(t, "id", "valid", time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)),
	} {
		_, err := r.Append(t.Context(), channel, "actor", "key", e)
		wantError(t, err, ErrInvalid)
	}
	valid := envelope(t, "id", "你好", *now)
	if got := mustAppend(t, r, channel, "actor", "key", valid); got.Envelope != valid {
		t.Fatalf("original receipt mismatch: %v", got)
	}
}
