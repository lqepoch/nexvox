package memory

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/session"
)

var _ sessionregistry.GenerationAuthority = (*SessionGenerationStore[sessionregistry.Principal])(nil)

func generationPrincipal(t *testing.T, tenant, user string) sessionregistry.Principal {
	t.Helper()
	tid, err := channel.ParseTenantID(tenant)
	if err != nil {
		t.Fatal(err)
	}
	p, err := sessionregistry.NewPrincipal(tid, user)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func generationStore(t *testing.T, capacity int) *SessionGenerationStore[sessionregistry.Principal] {
	t.Helper()
	store, err := NewSessionGenerationStore[sessionregistry.Principal](capacity)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func requireGeneration(t *testing.T, got session.Generation, err error, want session.Generation, wantErr error) {
	t.Helper()
	if got != want || !errors.Is(err, wantErr) {
		t.Fatalf("generation=%d, err=%v; want %d, %v", got, err, want, wantErr)
	}
}

func TestSessionGenerationRequiresExplicitInitAndNeverReusesCapacity(t *testing.T) {
	for _, invalid := range []int{-1, 0, maxSessionGenerationKeys + 1} {
		if store, err := NewSessionGenerationStore[sessionregistry.Principal](invalid); store != nil || !errors.Is(err, ErrInvalidSessionAuthority) {
			t.Fatalf("unsafe capacity %d accepted: %v", invalid, err)
		}
	}
	ctx := t.Context()
	store := generationStore(t, 1)
	a := generationPrincipal(t, "tenant-a", "same-user")
	b := generationPrincipal(t, "tenant-b", "same-user")
	gen, err := store.CurrentGeneration(nil, a)
	requireGeneration(t, gen, err, 0, ErrInvalidSessionAuthority)
	var zero SessionGenerationStore[sessionregistry.Principal]
	gen, err = zero.CurrentGeneration(ctx, a)
	requireGeneration(t, gen, err, 0, ErrInvalidSessionAuthority)
	gen, err = store.CurrentGeneration(ctx, a)
	requireGeneration(t, gen, err, 0, ErrSessionGenerationMissing)
	gen, err = store.CompareAndAdvance(ctx, a, 1)
	requireGeneration(t, gen, err, 0, ErrSessionGenerationMissing)
	gen, err = store.Initialize(ctx, sessionregistry.Principal{})
	requireGeneration(t, gen, err, 0, ErrInvalidSessionAuthority)
	gen, err = store.Initialize(ctx, a)
	requireGeneration(t, gen, err, 1, nil)
	gen, err = store.CompareAndAdvance(ctx, a, 0)
	requireGeneration(t, gen, err, 0, ErrInvalidSessionAuthority)
	gen, err = store.CompareAndAdvance(ctx, a, 1)
	requireGeneration(t, gen, err, 2, nil)
	gen, err = store.CompareAndAdvance(ctx, a, 1)
	requireGeneration(t, gen, err, 0, ErrSessionGenerationConflict)
	gen, err = store.Initialize(ctx, b)
	requireGeneration(t, gen, err, 0, ErrSessionGenerationFull)
	gen, err = store.Initialize(ctx, a)
	requireGeneration(t, gen, err, 2, nil)
	gen, err = store.CurrentGeneration(ctx, b)
	requireGeneration(t, gen, err, 0, ErrSessionGenerationMissing)
	gen, err = store.CurrentGeneration(ctx, a)
	requireGeneration(t, gen, err, 2, nil)
	if len(store.rows) != 1 {
		t.Fatalf("missing, invalid or full calls allocated rows: %d", len(store.rows))
	}
}

func TestSessionGenerationConcurrentAdvanceAndAtomicCapacity(t *testing.T) {
	t.Run("one revision winner", func(t *testing.T) {
		store := generationStore(t, 2)
		p := generationPrincipal(t, "tenant", "user")
		if _, err := store.Initialize(t.Context(), p); err != nil {
			t.Fatal(err)
		}
		var workers sync.WaitGroup
		start := make(chan struct{})
		results := make(chan error, 32)
		for range cap(results) {
			workers.Go(func() {
				<-start
				next, err := store.CompareAndAdvance(t.Context(), p, 1)
				if (err == nil && next != 2) || (err != nil && next != 0) {
					t.Errorf("invalid concurrent revision response: %d %v", next, err)
				}
				results <- err
			})
		}
		close(start)
		workers.Wait()
		close(results)
		successes, stale := 0, 0
		for err := range results {
			switch {
			case err == nil:
				successes++
			case errors.Is(err, ErrSessionGenerationConflict):
				stale++
			default:
				t.Fatal(err)
			}
		}
		if successes != 1 || stale != cap(results)-1 {
			t.Fatalf("concurrent CAS winners=%d conflicts=%d", successes, stale)
		}
		gen, err := store.CurrentGeneration(t.Context(), p)
		requireGeneration(t, gen, err, 2, nil)
	})
	t.Run("one capacity winner", func(t *testing.T) {
		store := generationStore(t, 1)
		a, b := generationPrincipal(t, "tenant-a", "u"), generationPrincipal(t, "tenant-b", "u")
		var workers sync.WaitGroup
		start := make(chan struct{})
		results := make(chan error, 2)
		for _, p := range []sessionregistry.Principal{a, b} {
			workers.Go(func() {
				<-start
				next, err := store.Initialize(t.Context(), p)
				if (err == nil && next != 1) || (err != nil && next != 0) {
					t.Errorf("invalid concurrent initialization response: %d %v", next, err)
				}
				results <- err
			})
		}
		close(start)
		workers.Wait()
		close(results)
		successes, full := 0, 0
		for err := range results {
			switch {
			case err == nil:
				successes++
			case errors.Is(err, ErrSessionGenerationFull):
				full++
			default:
				t.Fatal(err)
			}
		}
		if successes != 1 || full != 1 || len(store.rows) != 1 {
			t.Fatalf("concurrent allocation winners=%d full=%d rows=%d", successes, full, len(store.rows))
		}
	})
}

func TestSessionGenerationCancellationAndOverflowAreOpaque(t *testing.T) {
	store := generationStore(t, 1)
	p := generationPrincipal(t, "private-tenant", "private-account")
	if _, err := store.Initialize(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	key, err := generationKey(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.lockGeneration(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer stop()
	gen, err := store.CompareAndAdvance(ctx, p, 1)
	store.unlockGeneration()
	requireGeneration(t, gen, err, 0, context.DeadlineExceeded)
	gen, err = store.CurrentGeneration(t.Context(), p)
	requireGeneration(t, gen, err, 1, nil)
	store.rows[key] = sessionAuthorityRow{generation: math.MaxUint64}
	gen, err = store.CompareAndAdvance(t.Context(), p, math.MaxUint64)
	requireGeneration(t, gen, err, 0, ErrSessionGenerationExhausted)
	if strings.Contains(err.Error(), p.User()) || strings.Contains(err.Error(), p.Tenant().String()) {
		t.Fatal("authority error disclosed scoped identity")
	}
	gen, err = store.CurrentGeneration(t.Context(), p)
	requireGeneration(t, gen, err, math.MaxUint64, nil)
}

func TestBoundedRegistryUsesRetainedTenantScopedGeneration(t *testing.T) {
	ctx := t.Context()
	store := generationStore(t, 2)
	a := generationPrincipal(t, "tenant-a", "same")
	b := generationPrincipal(t, "tenant-b", "same")
	now := time.Unix(1_800_000_000, 0)
	r, err := sessionregistry.New(store, sessionregistry.Config{
		GlobalLimit: 2, PerUserLimit: 1, ConcurrentNotify: 1, Timeout: time.Second,
		RetryDelay: time.Second, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	old, err := session.New(now.Add(time.Minute), 1)
	if err != nil {
		t.Fatal(err)
	}
	noticeA, noticeB := 0, 0
	notifyA := func(context.Context) error { noticeA++; return nil }
	notifyB := func(context.Context) error { noticeB++; return nil }
	if h, err := r.Register(ctx, a, "conn", old, notifyA); h != nil || !errors.Is(err, sessionregistry.ErrUnavailable) {
		t.Fatalf("uninitialized authority implicitly admitted: %v", err)
	}
	for _, p := range []sessionregistry.Principal{a, b} {
		gen, err := store.Initialize(ctx, p)
		requireGeneration(t, gen, err, 1, nil)
	}
	handleA, err := r.Register(ctx, a, "conn", old, notifyA)
	if err != nil {
		t.Fatal(err)
	}
	handleB, err := r.Register(ctx, b, "conn", old, notifyB)
	if err != nil {
		t.Fatal(err)
	}
	defer handleB.Release()

	gen, err := store.CompareAndAdvance(ctx, a, 1)
	requireGeneration(t, gen, err, 2, nil)
	if err := handleA.Validate(ctx); !errors.Is(err, sessionregistry.ErrInactive) {
		t.Fatalf("old registration remained current: %v", err)
	}
	if err := handleB.Validate(ctx); err != nil {
		t.Fatalf("same account in other tenant was revoked: %v", err)
	}
	report, err := r.Reconcile(ctx, a)
	if err != nil || report != (sessionregistry.Reconciliation{Notified: 1, Pending: 1}) || noticeA != 1 || noticeB != 0 {
		t.Fatalf("wrong local notice scope or closure claim: %+v %v", report, err)
	}
	handleA.Release()
	// A detached account retains its generation independently of registry occupancy.
	// 账户脱离注册表后，其代次仍独立于注册表占用而保留。
	gen, err = store.Initialize(ctx, a)
	requireGeneration(t, gen, err, 2, nil)
	if h, err := r.Register(ctx, a, "conn", old, notifyA); h != nil || !errors.Is(err, sessionregistry.ErrInactive) {
		t.Fatalf("stale reconnect after full release revived: %v", err)
	}
	latest, err := session.New(now.Add(time.Minute), 2)
	if err != nil {
		t.Fatal(err)
	}
	newA, err := r.Register(ctx, a, "conn", latest, notifyA)
	if err != nil {
		t.Fatal(err)
	}
	defer newA.Release()
	if err := newA.Validate(ctx); err != nil {
		t.Fatalf("current re-registration not accepted: %v", err)
	}
}
