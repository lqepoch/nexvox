package moderation

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

type localStore struct {
	mu       sync.Mutex
	rows     map[Pair]Snapshot
	capacity int
	reads    atomic.Int64
	attempts atomic.Int64
	read     func(context.Context, Pair) (Snapshot, error)
	write    func(context.Context, uint64, Snapshot) error
	before   func()
}

func (s *localStore) Load(ctx context.Context, pair Pair) (Snapshot, error) {
	s.reads.Add(1)
	if s.read != nil {
		return s.read(ctx, pair)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	if row, ok := s.rows[pair]; ok {
		return row, nil
	}
	return Snapshot{Pair: pair}, nil
}

func (s *localStore) CompareAndSwap(ctx context.Context, expected uint64, next Snapshot) error {
	s.attempts.Add(1)
	if s.before != nil {
		s.before()
	}
	if s.write != nil {
		return s.write(ctx, expected, next)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	actual, found := s.rows[next.Pair]
	if actual.Revision != expected {
		return ErrConflict
	}
	if !next.valid(next.Pair) || expected == math.MaxUint64 || next.Revision != expected+1 ||
		(!found && len(s.rows) >= s.capacity) {
		return ErrUnavailable
	}
	s.rows[next.Pair] = next
	return nil
}

func subject(t *testing.T, tenant, id string) Principal {
	t.Helper()
	tenantID, err := channel.ParseTenantID(tenant)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := ParseSubjectID(id)
	if err != nil {
		t.Fatal(err)
	}
	return Principal{Tenant: tenantID, Subject: sub}
}

func fixtures(t *testing.T) (*Service, *localStore, Config, *time.Time) {
	t.Helper()
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	cfg := Config{Timeout: time.Second, MaxMute: time.Hour, Now: func() time.Time { return now }}
	s := &localStore{rows: make(map[Pair]Snapshot), capacity: 8}
	service, err := New(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return service, s, cfg, &now
}

func expectPolicy(t *testing.T, svc *Service, actor, peer Principal, action PrivateAction, want Decision, wantErr error) {
	t.Helper()
	d, err := svc.CheckPrivate(t.Context(), actor, peer, action)
	if d != want || !errors.Is(err, wantErr) {
		t.Fatalf("policy = %v, %v; want %v, %v", d, err, want, wantErr)
	}
}

func expectApply(t *testing.T, svc *Service, actor, peer Principal, m Mutation, want uint64, wantErr error) {
	t.Helper()
	revision, err := svc.Apply(t.Context(), actor, peer, m)
	if revision != want || !errors.Is(err, wantErr) {
		t.Fatalf("revision = %d, %v; want %d, %v", revision, err, want, wantErr)
	}
}

func TestBilateralBlockConcealsWithoutLeakingPeerRevision(t *testing.T) {
	svc, storage, _, _ := fixtures(t)
	a, b := subject(t, "tenant-a", "alpha"), subject(t, "tenant-a", "beta")
	aa, bb := subject(t, "tenant-b", "alpha"), subject(t, "tenant-b", "beta")
	expectPolicy(t, svc, a, b, Send, Permit, nil)
	expectPolicy(t, svc, b, a, History, Permit, nil)
	expectApply(t, svc, a, b, Mutation{Change: Block}, 1, nil)
	for _, op := range []PrivateAction{Send, History} {
		expectPolicy(t, svc, a, b, op, Conceal, nil)
		expectPolicy(t, svc, b, a, op, Conceal, nil)
		expectPolicy(t, svc, aa, bb, op, Permit, nil)
	}
	reads := storage.reads.Load()
	expectPolicy(t, svc, a, bb, Send, Conceal, nil)
	expectPolicy(t, svc, a, a, History, Conceal, nil)
	expectApply(t, svc, a, bb, Mutation{Change: Block}, 0, ErrInvalid)
	if storage.reads.Load() != reads {
		t.Fatal("invalid pair accessed scoped storage")
	}

	// The opposite owner can operate at revision zero despite the hidden block.
	// 即使存在隐蔽屏蔽，对方也仍可基于自己的零版本修改自身设置。
	expectApply(t, svc, b, a, Mutation{Change: Block}, 1, nil)
	expectApply(t, svc, a, b, Mutation{Change: Unblock}, 0, ErrConflict)
	expectApply(t, svc, a, b, Mutation{Change: Unblock, ExpectedRevision: 1}, 2, nil)
	expectPolicy(t, svc, b, a, History, Conceal, nil)
	expectApply(t, svc, b, a, Mutation{Change: Unblock, ExpectedRevision: 1}, 2, nil)
	expectPolicy(t, svc, a, b, Send, Permit, nil)
	expectApply(t, svc, b, a, Mutation{Change: Block}, 0, ErrConflict)
	pair := makePair(b, a)
	row := storage.rows[pair]
	if len(storage.rows) != 1 || row.Revision != 4 || row.Pair.Tenant() != a.Tenant ||
		row.Pair.First() != a.Subject || row.Pair.Second() != b.Subject {
		t.Fatal("bad pair namespace, canonical order, or tombstone")
	}
}

func TestDirectionalMuteRespectsExactExpiryAndHistory(t *testing.T) {
	svc, _, _, now := fixtures(t)
	a, b := subject(t, "tenant", "alpha"), subject(t, "tenant", "beta")
	until := now.Add(15 * time.Minute)
	expectApply(t, svc, a, b, Mutation{Change: Mute, Until: until}, 1, nil)
	expectPolicy(t, svc, a, b, Send, Permit, nil)
	expectPolicy(t, svc, b, a, Send, Deny, nil)
	expectPolicy(t, svc, b, a, History, Permit, nil)
	expectPolicy(t, svc, a, b, History, Permit, nil)
	*now = until.Add(-time.Nanosecond)
	expectPolicy(t, svc, b, a, Send, Deny, nil)
	*now = until
	expectPolicy(t, svc, b, a, Send, Permit, nil)
	expectApply(t, svc, a, b, Mutation{Change: Mute, ExpectedRevision: 1, Until: now.Add(time.Minute)}, 2, nil)
	expectApply(t, svc, b, a, Mutation{Change: Block}, 1, nil)
	expectPolicy(t, svc, b, a, Send, Conceal, nil)
	expectApply(t, svc, b, a, Mutation{Change: Unblock, ExpectedRevision: 1}, 2, nil)
	expectPolicy(t, svc, b, a, Send, Deny, nil)
	expectApply(t, svc, a, b, Mutation{Change: Unmute, ExpectedRevision: 2}, 3, nil)
	expectPolicy(t, svc, b, a, Send, Permit, nil)
}

func TestInvalidAuthorityAndClockFailClosed(t *testing.T) {
	svc, repo, cfg, now := fixtures(t)
	a, b := subject(t, "tenant", "alpha"), subject(t, "tenant", "beta")
	for _, invalid := range []Config{{}, {maxTimeout + 1, cfg.MaxMute, cfg.Now}, {cfg.Timeout, maxMute + 1, cfg.Now}} {
		if got, err := New(repo, invalid); got != nil || !errors.Is(err, ErrInvalid) {
			t.Fatal("invalid configuration accepted")
		}
	}
	for _, invalid := range []string{"", "raw|noncanonical", "account name"} {
		if _, err := ParseSubjectID(invalid); !errors.Is(err, ErrInvalid) {
			t.Fatal("malformed subject accepted")
		}
	}
	expectPolicy(t, svc, Principal{}, b, Send, Deny, ErrInvalid)
	expectPolicy(t, svc, a, b, 0, Deny, ErrInvalid)
	expectPolicy(t, &Service{}, a, b, History, Deny, ErrUnavailable)
	expectApply(t, &Service{}, a, b, Mutation{Change: Block}, 0, ErrUnavailable)
	for _, m := range []Mutation{{}, {Change: Block, Until: *now}, {Change: Mute, Until: *now}, {Change: Mute, Until: now.Add(2 * time.Hour)}} {
		expectApply(t, svc, a, b, m, 0, ErrInvalid)
	}
	*now = time.Time{}
	expectPolicy(t, svc, a, b, Send, Deny, ErrUnavailable)
	expectApply(t, svc, a, b, Mutation{Change: Mute}, 0, ErrUnavailable)

	repo.read = func(context.Context, Pair) (Snapshot, error) {
		return Snapshot{}, errors.New("private subject and authority details")
	}
	d, err := svc.CheckPrivate(t.Context(), a, b, History)
	if d != Deny || !errors.Is(err, ErrUnavailable) || strings.Contains(err.Error(), "private") {
		t.Fatalf("unexpected authority failure = %v, %v", d, err)
	}
	repo.read = func(_ context.Context, key Pair) (Snapshot, error) {
		return Snapshot{Pair: key, Revision: 1, First: Edge{Blocked: true}}, nil
	}
	expectPolicy(t, svc, a, b, History, Deny, ErrUnavailable)
	foreign := makePair(subject(t, "foreign", "alpha"), subject(t, "foreign", "beta"))
	repo.read = func(context.Context, Pair) (Snapshot, error) { return Snapshot{Pair: foreign}, nil }
	expectPolicy(t, svc, a, b, History, Deny, ErrUnavailable)
}

func TestAuthorityTimeBudgetAndBoundedCAS(t *testing.T) {
	svc, repo, cfg, _ := fixtures(t)
	a, b := subject(t, "tenant", "alpha"), subject(t, "tenant", "beta")
	cfg.Timeout = 15 * time.Millisecond
	svc, _ = New(repo, cfg)
	repo.read = func(ctx context.Context, key Pair) (Snapshot, error) {
		<-ctx.Done()
		return Snapshot{Pair: key}, nil
	}
	d, err := svc.CheckPrivate(t.Context(), a, b, History)
	if d != Deny || !errors.Is(err, ErrUnavailable) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("late authority = %v, %v", d, err)
	}
	repo.read = nil
	repo.write = func(context.Context, uint64, Snapshot) error { return ErrConflict }
	expectApply(t, svc, a, b, Mutation{Change: Block}, 0, ErrUnavailable)
	if repo.attempts.Load() != maxAttempts {
		t.Fatalf("unbounded CAS retries: %d", repo.attempts.Load())
	}
	repo.write = nil
	pair := makePair(a, b)
	repo.rows[pair] = Snapshot{Pair: pair, Revision: math.MaxUint64, First: Edge{Revision: math.MaxUint64}}
	expectApply(t, svc, a, b, Mutation{Change: Block, ExpectedRevision: math.MaxUint64}, 0, ErrUnavailable)
	if repo.rows[pair].Revision != math.MaxUint64 {
		t.Fatal("revision wrapped around")
	}
}

func TestConcurrentDirectionalChangesAreAtomicAndStaleSameSideFails(t *testing.T) {
	for _, sameSide := range []bool{false, true} {
		t.Run(map[bool]string{false: "opposite", true: "same"}[sameSide], func(t *testing.T) {
			svc, repo, _, _ := fixtures(t)
			a, b := subject(t, "tenant", "alpha"), subject(t, "tenant", "beta")
			reached := make(chan struct{}, 2)
			release := make(chan struct{})
			var n atomic.Uint64
			repo.before = func() {
				if n.Add(1) <= 2 {
					reached <- struct{}{}
					<-release
				}
			}
			type result struct {
				rev uint64
				err error
			}
			done := make(chan result, 2)
			update := func(a, b Principal) {
				n, err := svc.Apply(t.Context(), a, b, Mutation{Change: Block})
				done <- result{n, err}
			}
			go update(a, b)
			if sameSide {
				go update(a, b)
			} else {
				go update(b, a)
			}
			for range 2 {
				select {
				case <-reached:
				case <-time.After(time.Second):
					close(release)
					t.Fatal("did not reach concurrent CAS")
				}
			}
			close(release)
			var success, stale int
			for range 2 {
				got := <-done
				switch {
				case got.rev == 1 && got.err == nil:
					success++
				case got.rev == 0 && errors.Is(got.err, ErrConflict):
					stale++
				default:
					t.Fatalf("unexpected concurrent outcome = %+v", got)
				}
			}
			row := repo.rows[makePair(a, b)]
			if sameSide {
				if success != 1 || stale != 1 || !row.First.Blocked || row.Second.Blocked || row.Revision != 1 {
					t.Fatalf("same-side conflict not fenced: success=%d stale=%d row=%+v", success, stale, row)
				}
			} else if success != 2 || stale != 0 || !row.First.Blocked || !row.Second.Blocked ||
				row.Revision != 2 || row.First.Revision != 1 || row.Second.Revision != 1 {
				t.Fatalf("opposite edits lost or leaked: success=%d stale=%d row=%+v", success, stale, row)
			}
		})
	}
}
