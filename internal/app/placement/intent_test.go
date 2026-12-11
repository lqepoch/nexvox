package placement

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type memoryCASFixture struct {
	mu        sync.Mutex
	r         Record
	calls     int
	loseReply bool
	onWin     func()
}

func (m *memoryCASFixture) CompareAndSwap(_ context.Context, old, next Record) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	if m.r != old {
		return false, nil
	}
	m.r = next
	if m.onWin != nil {
		m.onWin()
	}
	if m.loseReply {
		return true, errors.New("synthetic private store detail")
	}
	return true, nil
}

func placementFixture(t *testing.T) (Key, Target, Record) {
	t.Helper()
	tenant, err := channel.ParseTenantID("tenant")
	if err != nil {
		t.Fatal(err)
	}
	intent, err := message.ParseID("intent")
	if err != nil {
		t.Fatal(err)
	}
	targetID, err := message.ParseID("target")
	if err != nil {
		t.Fatal(err)
	}
	key, target := Key{tenant, intent}, Target{targetID, 3}
	r, err := PlanReservation(key, target, "protected-placement-01", [32]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	return key, target, r
}

func TestStartRequiresExactConfirmedExistingReservation(t *testing.T) {
	key, target, r := placementFixture(t)
	store := &memoryCASFixture{}
	if eff, err := AdmitStart(t.Context(), store, r, key, target); eff != (Effect{}) || err != ErrMismatch {
		t.Fatal("unconfirmed reservation admitted Start")
	}
	store.r = r
	other := target
	other.Epoch++
	if eff, err := AdmitStart(t.Context(), store, r, key, other); eff != (Effect{}) || err != ErrMismatch || store.calls != 1 {
		t.Fatal("foreign target reached persistence")
	}
	foreign := key
	foreign.Tenant = channel.TenantID{}
	if eff, err := AdmitStart(t.Context(), store, r, foreign, target); eff != (Effect{}) || err != ErrMismatch || store.calls != 1 {
		t.Fatal("foreign tenant reached persistence")
	}
	proposal := r
	proposal.revision++
	if eff, err := AdmitStart(t.Context(), store, proposal, key, target); eff != (Effect{}) || err != ErrInvalid || store.calls != 1 {
		t.Fatal("invalid revision approved")
	}
	if eff, err := AdmitStart(t.Context(), store, r, key, target); eff != (Effect{start, target, r.providerID}) || err != nil {
		t.Fatal("exact committed reservation did not approve effect")
	}
	if got, err := store.r.Replay(key, target, r.fingerprint); got != store.r || err != nil || got.revision != 2 {
		t.Fatal("submit mark changed immutable intent")
	}
	if eff, err := AdmitStart(t.Context(), store, r, key, target); eff != (Effect{}) || err != ErrMismatch {
		t.Fatal("stale revision emitted another effect")
	}
}
func TestLosingCASReplyNeverReturnsStartOrReplacement(t *testing.T) {
	for _, kind := range []string{"lost-reply", "canceled-at-commit"} {
		t.Run(kind, func(t *testing.T) {
			key, target, r := placementFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			store := &memoryCASFixture{r: r, loseReply: kind == "lost-reply"}
			if kind == "canceled-at-commit" {
				store.onWin = cancel
			}
			if eff, err := AdmitStart(ctx, store, r, key, target); eff != (Effect{}) || err != ErrUncertain {
				t.Fatal("ambiguous/canceled CAS minted start authority")
			}
			if store.r.phase != submissionUncertain {
				t.Fatal("fixture never committed first effect mark")
			}
			if eff, err := Recover(store.r, key, target); eff != (Effect{describe, target, r.providerID}) || err != nil {
				t.Fatal("restart did not reconcile exact original target/id")
			}
			newTarget := target
			newTarget.Epoch++
			if eff, err := Recover(store.r, key, newTarget); eff != (Effect{}) || err != ErrMismatch {
				t.Fatal("restart picked different target")
			}
			if eff, err := AdmitStart(t.Context(), store, store.r, key, target); eff != (Effect{}) || err != ErrMismatch || store.calls != 1 {
				t.Fatal("uncertain commit was allowed to resubmit")
			}
			if eff, err := AdmitStart(t.Context(), store, r, key, target); eff != (Effect{}) || err != ErrMismatch {
				t.Fatal("older reserved snapshot bypassed committed mark")
			}
		})
	}
}

func TestConcurrentPlacementAdmissionHasOneWinner(t *testing.T) {
	key, target, r := placementFixture(t)
	store := &memoryCASFixture{r: r}
	out := make(chan Effect, 16)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			eff, err := AdmitStart(t.Context(), store, r, key, target)
			if err != nil && err != ErrMismatch {
				t.Error(err)
			}
			out <- eff
		})
	}
	wg.Wait()
	close(out)
	var wins int
	for eff := range out {
		if eff == (Effect{start, target, r.providerID}) {
			wins++
		} else if eff != (Effect{}) {
			t.Fatal("unexpected effect")
		}
	}
	if wins != 1 {
		t.Fatalf("approved %d start effects", wins)
	}
}

func TestPlacementInputAndCancellationFailClosed(t *testing.T) {
	key, target, r := placementFixture(t)
	for _, id := range []string{"", "contains_underscore", "../a", "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"} {
		if got, err := PlanReservation(key, target, id, r.fingerprint); got != (Record{}) || err != ErrInvalid {
			t.Fatal("invalid provider id accepted")
		}
	}
	if got, err := PlanReservation(key, target, r.providerID, [32]byte{}); got != (Record{}) || err != ErrInvalid {
		t.Fatal("empty fingerprint accepted")
	}
	store := &memoryCASFixture{r: r}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if eff, err := AdmitStart(ctx, store, r, key, target); eff != (Effect{}) || err != ErrUncertain || store.calls != 0 {
		t.Fatal("canceled work attempted mutation")
	}
	if eff, err := Recover(r, key, target); eff != (Effect{}) || err != ErrMismatch {
		t.Fatal("reserved state falsely assumed submission")
	}
}

func TestReplayUsesAuthorizedOriginalTargetAndConcealsConflict(t *testing.T) {
	key, original, r := placementFixture(t)
	latest := original
	latest.Epoch++
	if got, err := r.Replay(key, original, r.fingerprint); got != r || err != nil {
		t.Fatal("replay lost the originally reserved target")
	}
	for _, revoked := range []Target{{}, latest} {
		if got, err := r.Replay(key, revoked, r.fingerprint); got != (Record{}) || err != ErrMismatch {
			t.Fatal("revoked or rotated target redirected replay")
		}
		if got, err := r.Replay(key, revoked, [32]byte{2}); got != (Record{}) || err != ErrMismatch {
			t.Fatal("unapproved target exposed intent conflict")
		}
	}
	if got, err := r.Replay(key, original, [32]byte{2}); got != (Record{}) || err != ErrConflict {
		t.Fatal("authorized conflicting replay did not report conflict")
	}
}
