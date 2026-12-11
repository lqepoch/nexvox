package memory

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

func modPrincipal(t *testing.T, tenant, actor string) moderation.Principal {
	t.Helper()
	id, err := channel.ParseTenantID(tenant)
	if err != nil {
		t.Fatal(err)
	}
	subject, err := moderation.ParseSubjectID(actor)
	if err != nil {
		t.Fatal(err)
	}
	return moderation.Principal{Tenant: id, Subject: subject}
}

func modService(t *testing.T, repository moderation.Repository, now func() time.Time) *moderation.Service {
	t.Helper()
	service, err := moderation.New(repository, moderation.Config{
		Timeout: time.Second, MaxMute: time.Hour, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func modRepo(t *testing.T, capacity int) *ModerationRepository {
	t.Helper()
	repo, err := NewModerationRepository(capacity)
	if err != nil {
		t.Fatal(err)
	}
	return repo
}

func expectModeration(t *testing.T, svc *moderation.Service, actor, peer moderation.Principal, action moderation.PrivateAction, want moderation.Decision) {
	t.Helper()
	got, err := svc.CheckPrivate(t.Context(), actor, peer, action)
	if err != nil || got != want {
		t.Fatalf("moderation action %d=%d %v, want %d", action, got, err, want)
	}
}

func applyModeration(t *testing.T, svc *moderation.Service, actor, peer moderation.Principal, m moderation.Mutation, want uint64) {
	t.Helper()
	if got, err := svc.Apply(t.Context(), actor, peer, m); err != nil || got != want {
		t.Fatalf("change %d => revision %d, error %v; expected %d", m.Change, got, err, want)
	}
}

func TestMemoryModerationServiceBlockMuteAndTenantIsolation(t *testing.T) {
	repo := modRepo(t, 4)
	now := time.Unix(1_800_000_000, 0).UTC()
	service := modService(t, repo, func() time.Time { return now })
	a, b := modPrincipal(t, "t1", "alice"), modPrincipal(t, "t1", "bob")
	otherA, otherB := modPrincipal(t, "t2", "alice"), modPrincipal(t, "t2", "bob")

	expectModeration(t, service, a, b, moderation.Send, moderation.Permit)
	applyModeration(t, service, a, b, moderation.Mutation{Change: moderation.Block}, 1)
	applyModeration(t, service, b, a, moderation.Mutation{Change: moderation.Block}, 1)
	for _, action := range []moderation.PrivateAction{moderation.Send, moderation.History} {
		expectModeration(t, service, a, b, action, moderation.Conceal)
		expectModeration(t, service, b, a, action, moderation.Conceal)
		expectModeration(t, service, otherA, otherB, action, moderation.Permit)
		expectModeration(t, service, a, otherB, action, moderation.Conceal)
	}
	applyModeration(t, service, a, b, moderation.Mutation{Change: moderation.Unblock, ExpectedRevision: 1}, 2)
	expectModeration(t, service, a, b, moderation.Send, moderation.Conceal)
	if revision, err := service.Apply(t.Context(), a, b, moderation.Mutation{Change: moderation.Block, ExpectedRevision: 1}); revision != 0 || !errors.Is(err, moderation.ErrConflict) {
		t.Fatalf("stale owner update admitted or leaked revision: %d %v", revision, err)
	}
	applyModeration(t, service, b, a, moderation.Mutation{Change: moderation.Unblock, ExpectedRevision: 1}, 2)
	expectModeration(t, service, a, b, moderation.Send, moderation.Permit)

	until := now.Add(30 * time.Minute)
	applyModeration(t, service, b, a, moderation.Mutation{Change: moderation.Mute, ExpectedRevision: 2, Until: until}, 3)
	expectModeration(t, service, a, b, moderation.Send, moderation.Deny)
	expectModeration(t, service, b, a, moderation.Send, moderation.Permit)
	expectModeration(t, service, a, b, moderation.History, moderation.Permit)
	expectModeration(t, service, otherA, otherB, moderation.Send, moderation.Permit)
	now = until
	expectModeration(t, service, a, b, moderation.Send, moderation.Permit)
}

type pairTap struct {
	moderation.Repository
	key *moderation.Pair
}

func (r pairTap) Load(ctx context.Context, pair moderation.Pair) (moderation.Snapshot, error) {
	*r.key = pair
	return r.Repository.Load(ctx, pair)
}

func modKey(t *testing.T, repo moderation.Repository, a, b moderation.Principal) moderation.Pair {
	t.Helper()
	var pair moderation.Pair
	svc := modService(t, pairTap{Repository: repo, key: &pair}, time.Now)
	if _, err := svc.CheckPrivate(t.Context(), a, b, moderation.History); err != nil {
		t.Fatal(err)
	}
	if pair.First().String() == "" {
		t.Fatal("service did not construct an authoritative pair")
	}
	return pair
}

func TestModerationCASCapacityAndMalformedWrites(t *testing.T) {
	for _, invalid := range []int{-1, 0, maxModerationPairs + 1} {
		if r, err := NewModerationRepository(invalid); r != nil || !errors.Is(err, moderation.ErrInvalid) {
			t.Fatalf("invalid capacity %d accepted: %v", invalid, err)
		}
	}
	repo := modRepo(t, 1)
	a, b, c := modPrincipal(t, "t", "a"), modPrincipal(t, "t", "b"), modPrincipal(t, "t", "c")
	ab, ac := modKey(t, repo, a, b), modKey(t, repo, a, c)
	ctx := t.Context()
	if empty, err := repo.Load(ctx, ab); empty != (moderation.Snapshot{Pair: ab}) || err != nil {
		t.Fatalf("missing state was not explicit zero-revision: %+v %v", empty, err)
	}
	if _, err := repo.Load(ctx, moderation.Pair{}); !errors.Is(err, moderation.ErrInvalid) {
		t.Fatalf("invalid lookup accepted: %v", err)
	}
	for _, tc := range []struct {
		expected uint64
		next     moderation.Snapshot
	}{
		{0, moderation.Snapshot{}},
		{math.MaxUint64, moderation.Snapshot{Pair: ab}},
		{0, moderation.Snapshot{Pair: ab, Revision: 2, First: moderation.Edge{Revision: 2}}},
		{0, moderation.Snapshot{Pair: ab, Revision: 1, First: moderation.Edge{Revision: 2}}},
		{0, moderation.Snapshot{Pair: ab, Revision: 1, First: moderation.Edge{Blocked: true}, Second: moderation.Edge{Revision: 1}}},
		{0, moderation.Snapshot{Pair: ab, Revision: 1}},
	} {
		if err := repo.CompareAndSwap(ctx, tc.expected, tc.next); !errors.Is(err, moderation.ErrInvalid) {
			t.Fatalf("malformed write accepted or returned conflict: %v", err)
		}
	}
	if len(repo.rows) != 0 {
		t.Fatal("invalid writes allocated capacity")
	}

	first := moderation.Snapshot{Pair: ab, Revision: 1, First: moderation.Edge{Revision: 1, Blocked: true}}
	if err := repo.CompareAndSwap(ctx, 0, first); err != nil {
		t.Fatal(err)
	}
	if err := repo.CompareAndSwap(ctx, 0, first); !errors.Is(err, moderation.ErrConflict) {
		t.Fatalf("valid stale CAS was not a conflict: %v", err)
	}
	alteredOther := moderation.Snapshot{Pair: ab, Revision: 2, First: moderation.Edge{Revision: 1}, Second: moderation.Edge{Revision: 1, Blocked: true}}
	if err := repo.CompareAndSwap(ctx, 1, alteredOther); !errors.Is(err, moderation.ErrInvalid) {
		t.Fatalf("CAS rewrote peer's edge without its revision: %v", err)
	}
	if after, err := repo.Load(ctx, ab); err != nil || after != first {
		t.Fatalf("rejected writes changed state: %+v %v", after, err)
	}

	newPair := moderation.Snapshot{Pair: ac, Revision: 1, First: moderation.Edge{Revision: 1, Blocked: true}}
	if err := repo.CompareAndSwap(ctx, 0, newPair); !errors.Is(err, ErrModerationFull) {
		t.Fatalf("capacity failure was not explicit: %v", err)
	}
	missing, err := repo.Load(ctx, ac)
	if err != nil || missing != (moderation.Snapshot{Pair: ac}) || len(repo.rows) != 1 {
		t.Fatalf("capacity error evicted or allocated a row: %+v %v", missing, err)
	}

	svc := modService(t, repo, time.Now)
	if version, err := svc.Apply(ctx, a, c, moderation.Mutation{Change: moderation.Block}); version != 0 ||
		!errors.Is(err, moderation.ErrUnavailable) || errors.Is(err, ErrModerationFull) {
		t.Fatalf("service exposed storage capacity or accepted the unavailable mutation: %d %v", version, err)
	}

	cleared := moderation.Snapshot{Pair: ab, Revision: 2, First: moderation.Edge{Revision: 2}}
	if err := repo.CompareAndSwap(ctx, 1, cleared); err != nil {
		t.Fatalf("capacity blocked updating existing pair: %v", err)
	}
	if kept, err := repo.Load(ctx, ab); err != nil || kept != cleared {
		t.Fatalf("cleared record lost revision: %+v %v", kept, err)
	}
	if err := repo.CompareAndSwap(ctx, 0, newPair); !errors.Is(err, ErrModerationFull) {
		t.Fatalf("cleared pair was silently evicted: %v", err)
	}
}

type synchronizedModerationRepo struct {
	moderation.Repository
	calls     atomic.Int32
	conflicts atomic.Int32
	both      chan struct{}
}

func (r *synchronizedModerationRepo) Load(ctx context.Context, key moderation.Pair) (moderation.Snapshot, error) {
	state, err := r.Repository.Load(ctx, key)
	if err != nil {
		return state, err
	}
	n := r.calls.Add(1)
	if n == 2 {
		close(r.both)
	}
	if n <= 2 {
		select {
		case <-r.both:
		case <-ctx.Done():
			return moderation.Snapshot{}, ctx.Err()
		}
	}
	return state, nil
}

func (r *synchronizedModerationRepo) CompareAndSwap(ctx context.Context, expected uint64, next moderation.Snapshot) error {
	err := r.Repository.CompareAndSwap(ctx, expected, next)
	if errors.Is(err, moderation.ErrConflict) {
		r.conflicts.Add(1)
	}
	return err
}

func TestMemoryModerationRetriesParallelIndependentOwners(t *testing.T) {
	repo := modRepo(t, 1)
	barrier := &synchronizedModerationRepo{Repository: repo, both: make(chan struct{})}
	a, b := modPrincipal(t, "tenant", "a"), modPrincipal(t, "tenant", "b")
	start := time.Unix(1_800_000_000, 0).UTC()
	svc := modService(t, barrier, func() time.Time { return start })
	var parallel sync.WaitGroup
	results := make(chan uint64, 2)
	for _, tc := range []struct {
		actor, peer moderation.Principal
		cmd         moderation.Mutation
	}{
		{a, b, moderation.Mutation{Change: moderation.Block}},
		{b, a, moderation.Mutation{Change: moderation.Mute, Until: start.Add(time.Minute)}},
	} {
		parallel.Go(func() {
			version, err := svc.Apply(t.Context(), tc.actor, tc.peer, tc.cmd)
			if err != nil {
				t.Errorf("an independent owner lost its update: %v", err)
			}
			results <- version
		})
	}
	parallel.Wait()
	close(results)
	for version := range results {
		if version != 1 {
			t.Errorf("wrong public directional revision: %d", version)
		}
	}
	if barrier.conflicts.Load() != 1 || barrier.calls.Load() != 3 {
		t.Fatalf("expected one real concurrent CAS conflict and retry: reads=%d conflicts=%d", barrier.calls.Load(), barrier.conflicts.Load())
	}
	state, err := repo.Load(t.Context(), modKey(t, repo, a, b))
	if err != nil || state.Revision != 2 || state.First.Revision != 1 || state.Second.Revision != 1 ||
		!state.First.Blocked || !state.Second.MutedUntil.Equal(start.Add(time.Minute)) {
		t.Fatalf("lost owner state: %+v %v", state, err)
	}
	expectModeration(t, svc, a, b, moderation.Send, moderation.Conceal)
}

func TestModerationWaitingForCapacityLockHonorsCancellation(t *testing.T) {
	repo := modRepo(t, 1)
	a, b := modPrincipal(t, "t", "a"), modPrincipal(t, "t", "b")
	key := modKey(t, repo, a, b)
	if _, err := (*ModerationRepository)(nil).Load(t.Context(), key); !errors.Is(err, moderation.ErrUnavailable) {
		t.Fatalf("nil repository accepted: %v", err)
	}
	if _, err := repo.Load(nil, key); !errors.Is(err, moderation.ErrInvalid) {
		t.Fatalf("nil context accepted: %v", err)
	}
	if err := repo.lock(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer repo.unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := repo.Load(ctx, key); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked Load ignored its context: %v", err)
	}
	if err := repo.CompareAndSwap(ctx, 0, moderation.Snapshot{
		Pair: key, Revision: 1, First: moderation.Edge{Revision: 1},
	}); !errors.Is(err, context.DeadlineExceeded) || len(repo.rows) != 0 {
		t.Fatalf("expired CAS wrote state or returned wrong error: %v", err)
	}
}

func TestModerationCapacityAllocationIsAtomic(t *testing.T) {
	repo := modRepo(t, 1)
	a, b := modPrincipal(t, "t1", "a"), modPrincipal(t, "t1", "b")
	c, d := modPrincipal(t, "t2", "a"), modPrincipal(t, "t2", "b")
	left, right := modKey(t, repo, a, b), modKey(t, repo, c, d)
	start := make(chan struct{})
	results := make(chan error, 2)
	var all sync.WaitGroup
	for _, key := range []moderation.Pair{left, right} {
		all.Go(func() {
			<-start
			results <- repo.CompareAndSwap(t.Context(), 0, moderation.Snapshot{
				Pair: key, Revision: 1, First: moderation.Edge{Revision: 1, Blocked: true},
			})
		})
	}
	close(start)
	all.Wait()
	close(results)
	var accepted, full int
	for err := range results {
		switch {
		case err == nil:
			accepted++
		case errors.Is(err, ErrModerationFull):
			full++
		default:
			t.Fatal(err)
		}
	}
	if accepted != 1 || full != 1 || len(repo.rows) != 1 {
		t.Fatalf("capacity race was not atomic: accepted=%d full=%d rows=%d", accepted, full, len(repo.rows))
	}
}
