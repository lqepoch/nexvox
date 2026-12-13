package sessionrevocation

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/session"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
)

type store = memory.SessionGenerationStore[sessionregistry.Principal]

func testStore(t *testing.T) *store {
	t.Helper()
	s, err := memory.NewSessionGenerationStore[sessionregistry.Principal](8)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func testPrincipal(t *testing.T, tenant string) sessionregistry.Principal {
	t.Helper()
	tid, err := channel.ParseTenantID(tenant)
	if err != nil {
		t.Fatal(err)
	}
	p, err := sessionregistry.NewPrincipal(tid, "same-user")
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func testNow() time.Time { return time.Unix(1_800_000_000, 0).UTC() }

func testConfig(clock func() time.Time) Config {
	return Config{AuthorityTimeout: time.Second, ReconcileTimeout: time.Second,
		Registry: sessionregistry.Config{GlobalLimit: 8, PerUserLimit: 2, ConcurrentNotify: 1,
			Timeout: time.Second, RetryDelay: time.Second, Now: clock}}
}

func testOwner(t *testing.T, authority Authority, cfg Config) *Owner {
	t.Helper()
	owner, err := New(authority, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return owner
}

func initialize(t *testing.T, s *store, p sessionregistry.Principal) {
	t.Helper()
	if gen, err := s.Initialize(t.Context(), p); err != nil || gen != 1 {
		t.Fatalf("unexpected initial generation: %d %v", gen, err)
	}
}

func register(t *testing.T, o *Owner, p sessionregistry.Principal, gen session.Generation, callback sessionregistry.Notify) *sessionregistry.Registration {
	t.Helper()
	lifetime, err := session.New(testNow().Add(time.Minute), gen)
	if err != nil {
		t.Fatal(err)
	}
	registration, err := o.Registry().Register(t.Context(), p, "shared-connection-id", lifetime, callback)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(registration.Release)
	return registration
}

func requireCurrent(t *testing.T, s *store, p sessionregistry.Principal, want session.Generation) {
	t.Helper()
	if got, err := s.CurrentGeneration(t.Context(), p); err != nil || got != want {
		t.Fatalf("current generation %d, %v; want %d", got, err, want)
	}
}

func rejectStaleReconnect(t *testing.T, o *Owner, p sessionregistry.Principal) {
	t.Helper()
	old, err := session.New(testNow().Add(time.Minute), 1)
	if err != nil {
		t.Fatal(err)
	}
	h, err := o.Registry().Register(t.Context(), p, "fresh-socket", old, func(context.Context) error { return nil })
	if h != nil || !errors.Is(err, sessionregistry.ErrInactive) {
		t.Fatalf("old generation reconnected: %v", err)
	}
}

func TestRevocationCommitsBeforeNoticeAndIsScopedAndIdempotent(t *testing.T) {
	s := testStore(t)
	a, b := testPrincipal(t, "tenant-a"), testPrincipal(t, "tenant-b")
	initialize(t, s, a)
	initialize(t, s, b)
	now := testNow()
	owner := testOwner(t, s, testConfig(func() time.Time { return now }))
	calls := 0
	ha := register(t, owner, a, 1, func(ctx context.Context) error {
		calls++
		if gen, err := s.CurrentGeneration(ctx, a); err != nil || gen != 2 {
			t.Errorf("notice sent before authoritative fence: %d %v", gen, err)
		}
		if calls == 1 {
			return errors.New("private notification implementation details")
		}
		return nil
	})
	hb := register(t, owner, b, 1, func(context.Context) error {
		t.Error("same username/connection ID in another tenant was notified")
		return nil
	})
	result, err := owner.Revoke(t.Context(), a, 1)
	if !errors.Is(err, ErrLocalPending) || strings.Contains(err.Error(), "private") ||
		result.Generation != 2 || result.Evidence != AdvancedByThisCall || result.Local != LocalUnconfirmed ||
		result.Details != (sessionregistry.Reconciliation{Failed: 1, Pending: 1}) {
		t.Fatalf("lost notification altered fence or leaked details: %+v %v", result, err)
	}
	requireCurrent(t, s, a, 2)
	requireCurrent(t, s, b, 1)
	rejectStaleReconnect(t, owner, a)
	if err := hb.Validate(t.Context()); err != nil {
		t.Fatalf("foreign tenant was fenced: %v", err)
	}
	if err := ha.Validate(t.Context()); !errors.Is(err, sessionregistry.ErrInactive) {
		t.Fatalf("revoked socket still validated: %v", err)
	}

	now = now.Add(time.Second)
	retry, err := owner.Revoke(t.Context(), a, 1)
	if !errors.Is(err, ErrLocalPending) || retry.Generation != 2 || retry.Evidence != ObservedNewer ||
		retry.Local != LocalPending || retry.Details != (sessionregistry.Reconciliation{Notified: 1, Pending: 1}) || calls != 2 {
		t.Fatalf("same expected did not reconcile without advance, or forged close acknowledgement: %+v %v", retry, err)
	}
	ha.Release()
	final, err := owner.Revoke(t.Context(), a, 1)
	if err != nil || final.Generation != 2 || final.Evidence != ObservedNewer || final.Local != LocalNoPending || calls != 2 {
		t.Fatalf("confirmed local release not reflected accurately: %+v %v", final, err)
	}
	requireCurrent(t, s, a, 2)
}

type wrappedAuthority struct {
	*store
	advance func(context.Context, sessionregistry.Principal, session.Generation) (session.Generation, error)
}

func (a wrappedAuthority) CompareAndAdvance(ctx context.Context, p sessionregistry.Principal, gen session.Generation) (session.Generation, error) {
	return a.advance(ctx, p, gen)
}

func TestLostAckObservationDoesNotInventCASOwnership(t *testing.T) {
	s := testStore(t)
	p := testPrincipal(t, "tenant")
	initialize(t, s, p)
	owner := testOwner(t, wrappedAuthority{store: s, advance: func(ctx context.Context, p sessionregistry.Principal, expected session.Generation) (session.Generation, error) {
		if _, err := s.CompareAndAdvance(ctx, p, expected); err != nil {
			return 0, err
		}
		return 0, errors.New("synthetic response lost after commit")
	}}, testConfig(testNow))
	report, err := owner.Revoke(t.Context(), p, 1)
	if err != nil || report.Generation != 2 || report.Evidence != ObservedNewer || report.Local != LocalNoPending {
		t.Fatalf("fresh post-error read misclassified commit responsibility: %+v %v", report, err)
	}
	requireCurrent(t, s, p, 2)
}

func TestCanceledCallerKeepsCommitEvenWhenAcknowledgementIsLost(t *testing.T) {
	for _, ack := range []bool{false, true} {
		name := "lost acknowledged response"
		if ack {
			name = "confirmed response"
		}
		t.Run(name, func(t *testing.T) {
			s := testStore(t)
			p := testPrincipal(t, "tenant")
			initialize(t, s, p)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			owner := testOwner(t, wrappedAuthority{store: s, advance: func(op context.Context, p sessionregistry.Principal, expected session.Generation) (session.Generation, error) {
				gen, err := s.CompareAndAdvance(op, p, expected)
				if err != nil {
					return 0, err
				}
				cancel()
				if !ack {
					return 0, errors.New("response not confirmed")
				}
				return gen, nil
			}}, testConfig(testNow))
			notices := 0
			_ = register(t, owner, p, 1, func(context.Context) error { notices++; return nil })
			res, err := owner.Revoke(ctx, p, 1)
			if ack {
				if !errors.Is(err, ErrLocalPending) || res.Generation != 2 || res.Evidence != AdvancedByThisCall || res.Local != LocalNotAttempted {
					t.Fatalf("known fence discarded after caller canceled: %+v %v", res, err)
				}
			} else if !errors.Is(err, ErrUnconfirmed) || res != (Result{}) {
				t.Fatalf("unconfirmed commit was misrepresented: %+v %v", res, err)
			}
			requireCurrent(t, s, p, 2)
			rejectStaleReconnect(t, owner, p)
			if notices != 0 {
				t.Fatalf("canceled request notified without reconciliation context: %d", notices)
			}
			retried, err := owner.Revoke(t.Context(), p, 1)
			if !errors.Is(err, ErrLocalPending) || retried.Generation != 2 || retried.Evidence != ObservedNewer ||
				retried.Local != LocalPending || notices != 1 {
				t.Fatalf("retry did not reconcile an observed fence: %+v %v", retried, err)
			}
			requireCurrent(t, s, p, 2)
		})
	}
}

func TestNotifyTimeoutDoesNotRollbackConfirmedFence(t *testing.T) {
	s := testStore(t)
	p := testPrincipal(t, "tenant")
	initialize(t, s, p)
	cfg := testConfig(testNow)
	cfg.ReconcileTimeout = 20 * time.Millisecond
	owner := testOwner(t, s, cfg)
	callbackReturned := false
	_ = register(t, owner, p, 1, func(ctx context.Context) error {
		<-ctx.Done()
		callbackReturned = true
		return ctx.Err()
	})
	res, err := owner.Revoke(t.Context(), p, 1)
	if !errors.Is(err, ErrLocalPending) || res.Generation != 2 || res.Evidence != AdvancedByThisCall ||
		res.Local != LocalUnconfirmed || res.Details != (sessionregistry.Reconciliation{Failed: 1, Pending: 1}) ||
		!callbackReturned || owner.Registry().Stats().InFlight != 0 {
		t.Fatalf("timed-out notification discarded fence or abandoned work: %+v %v", res, err)
	}
	requireCurrent(t, s, p, 2)
	rejectStaleReconnect(t, owner, p)
}

type firstTwoReadBarrier struct {
	*store
	reads atomic.Int32
	ready chan struct{}
}

func (a *firstTwoReadBarrier) CurrentGeneration(ctx context.Context, p sessionregistry.Principal) (session.Generation, error) {
	value, err := a.store.CurrentGeneration(ctx, p)
	n := a.reads.Add(1)
	if n == 2 {
		close(a.ready)
	}
	if n <= 2 {
		select {
		case <-a.ready:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return value, err
}

func TestConcurrentSameExpectedProducesOneAdvance(t *testing.T) {
	s := testStore(t)
	p := testPrincipal(t, "tenant")
	initialize(t, s, p)
	auth := &firstTwoReadBarrier{store: s, ready: make(chan struct{})}
	owner := testOwner(t, auth, testConfig(testNow))
	var all sync.WaitGroup
	results := make(chan Result, 2)
	for range 2 {
		all.Go(func() {
			outcome, err := owner.Revoke(t.Context(), p, 1)
			if err != nil || outcome.Generation != 2 || outcome.Local != LocalNoPending {
				t.Errorf("concurrent revocation failed: %+v %v", outcome, err)
			}
			results <- outcome
		})
	}
	all.Wait()
	close(results)
	advanced, observed := 0, 0
	for result := range results {
		switch result.Evidence {
		case AdvancedByThisCall:
			advanced++
		case ObservedNewer:
			observed++
		default:
			t.Fatalf("missing authoritative evidence: %+v", result)
		}
	}
	if advanced != 1 || observed != 1 {
		t.Fatalf("expected one atomic advancement and one observation; got %d, %d", advanced, observed)
	}
	requireCurrent(t, s, p, 2)
}

type fixedAuthority struct{ generation session.Generation }

func (a fixedAuthority) CurrentGeneration(context.Context, sessionregistry.Principal) (session.Generation, error) {
	return a.generation, nil
}
func (fixedAuthority) CompareAndAdvance(context.Context, sessionregistry.Principal, session.Generation) (session.Generation, error) {
	panic("unexpected advance")
}

func TestRefusesInvalidMissingAheadOrExhaustedFence(t *testing.T) {
	p := testPrincipal(t, "tenant")
	s := testStore(t)
	if _, err := New(nil, testConfig(testNow)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil authority accepted: %v", err)
	}
	bad := testConfig(testNow)
	bad.Registry.GlobalLimit = 0
	if _, err := New(s, bad); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad registry accepted: %v", err)
	}
	o := testOwner(t, s, testConfig(testNow))
	if _, err := o.Revoke(t.Context(), p, 0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown expected generation accepted: %v", err)
	}
	if r, err := o.Revoke(t.Context(), p, 1); !errors.Is(err, ErrUnconfirmed) || r != (Result{}) {
		t.Fatalf("uninitialized authority emitted confirmation: %+v %v", r, err)
	}
	initialize(t, s, p)
	if _, err := o.Revoke(t.Context(), p, 2); !errors.Is(err, ErrExpectedAhead) {
		t.Fatalf("ahead generation accepted: %v", err)
	}
	requireCurrent(t, s, p, 1)
	exhausted := testOwner(t, fixedAuthority{generation: math.MaxUint64}, testConfig(testNow))
	if _, err := exhausted.Revoke(t.Context(), p, math.MaxUint64); !errors.Is(err, ErrExhausted) {
		t.Fatalf("max generation could wrap: %v", err)
	}
}

func TestAmbiguousOldReadDoesNotNotifyOrInventFailure(t *testing.T) {
	s := testStore(t)
	p := testPrincipal(t, "tenant")
	initialize(t, s, p)
	attempts := 0
	owner := testOwner(t, wrappedAuthority{store: s, advance: func(ctx context.Context, p sessionregistry.Principal, expected session.Generation) (session.Generation, error) {
		attempts++
		if attempts == 1 {
			return 0, errors.New("request status unknown; commit may still be in flight")
		}
		return s.CompareAndAdvance(ctx, p, expected)
	}}, testConfig(testNow))
	notices := 0
	handle := register(t, owner, p, 1, func(context.Context) error { notices++; return nil })
	result, err := owner.Revoke(t.Context(), p, 1)
	if !errors.Is(err, ErrUnconfirmed) || result != (Result{}) || notices != 0 {
		t.Fatalf("unconfirmed stale read produced authority or a notice: %+v %v", result, err)
	}
	if err := handle.Validate(t.Context()); err != nil {
		t.Fatalf("no commit was confirmed and old authority was not changed: %v", err)
	}
	retry, err := owner.Revoke(t.Context(), p, 1)
	if !errors.Is(err, ErrLocalPending) || retry.Evidence != AdvancedByThisCall || retry.Generation != 2 || notices != 1 {
		t.Fatalf("same expected did not safely resume revocation: %+v %v", retry, err)
	}
}

func TestSplitRegistryReaderMustObserveTheCommittedGeneration(t *testing.T) {
	writer, reader := testStore(t), testStore(t)
	principal := testPrincipal(t, "tenant")
	initialize(t, writer, principal)
	initialize(t, reader, principal)
	owner, err := NewWithGenerationReader(writer, reader, testConfig(testNow))
	if err != nil {
		t.Fatal(err)
	}
	notices := 0
	var handle *sessionregistry.Registration
	handle = register(t, owner, principal, 1, func(context.Context) error {
		notices++
		handle.Release()
		return nil
	})
	result, err := owner.Revoke(t.Context(), principal, 1)
	if !errors.Is(err, ErrLocalPending) || result.Generation != 2 || result.Evidence != AdvancedByThisCall ||
		result.Local != LocalUnconfirmed || notices != 0 || owner.Registry().Stats().Occupancy != 1 {
		t.Fatalf("stale reader incorrectly confirmed local reconciliation: %+v %v", result, err)
	}
	requireCurrent(t, writer, principal, 2)
	if _, err := reader.CompareAndAdvance(t.Context(), principal, 1); err != nil {
		t.Fatal(err)
	}
	result, err = owner.Revoke(t.Context(), principal, 1)
	if err != nil || result.Generation != 2 || result.Evidence != ObservedNewer || notices != 1 ||
		owner.Registry().Stats().Occupancy != 0 {
		t.Fatalf("confirmation did not resume after the committed generation became readable: %+v %v", result, err)
	}
}
