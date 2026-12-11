package startup

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
)

func plan(events *[]string) (Approval, []Step) {
	f := func(event string) func(context.Context) error {
		return func(ctx context.Context) error {
			if _, ok := ctx.Deadline(); !ok {
				return errors.New("missing deadline")
			}
			*events = append(*events, event)
			return nil
		}
	}
	a := Approval{Required: []string{"one", "two", "three"}, Check: f("check"), CheckBudget: time.Second, StartupBudget: 6 * time.Second, DrainBudget: time.Second, CleanupBudget: 5 * time.Second}
	steps := []Step{}
	for _, name := range []string{"three", "one", "two"} {
		steps = append(steps, Step{name, f("start:" + name), f("close:" + name), time.Second, time.Second})
	}
	return a, steps
}
func mustNew(t *testing.T, a Approval, s []Step) *Coordinator {
	t.Helper()
	c, err := New(a, s)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func requireEvents(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestRejectedPlansDoNotRun(t *testing.T) {
	for name, mutate := range map[string]func(*Approval, []Step){
		"unknown":            func(a *Approval, _ []Step) { a.Required[2] = "unknown" },
		"duplicate-required": func(a *Approval, _ []Step) { a.Required[2] = a.Required[1] },
		"duplicate-hook":     func(_ *Approval, s []Step) { s[2].Name = s[1].Name },
		"missing-check":      func(a *Approval, _ []Step) { a.Check = nil },
		"missing-hook":       func(_ *Approval, s []Step) { s[0].Close = nil },
		"total-budget":       func(a *Approval, _ []Step) { a.StartupBudget = 4 * time.Second },
		"zero-budget":        func(_ *Approval, s []Step) { s[0].CloseBudget = 0 },
		"oversized-budget":   func(a *Approval, _ []Step) { a.DrainBudget = time.Hour },
	} {
		t.Run(name, func(t *testing.T) {
			var e []string
			a, s := plan(&e)
			mutate(&a, s)
			if c, err := New(a, s); c != nil || !errors.Is(err, ErrPlan) || len(e) != 0 {
				t.Fatalf("invalid plan was not rejected: %v", err)
			}
		})
	}
}

func TestAdmissionAndRetryDrain(t *testing.T) {
	var e []string
	a, s := plan(&e)
	c := mustNew(t, a, s)
	a.Required[0] = "changed"
	s[0].Start = nil
	if c.State() != lifecycle.NotReady {
		t.Fatal("initial readiness")
	}
	if _, ok := c.Admit(); ok {
		t.Fatal("admitted before startup")
	}
	if err := c.Start(context.Background()); err != nil || c.State() != lifecycle.Ready {
		t.Fatalf("failed startup: %v", err)
	}
	done, ok := c.Admit()
	if !ok {
		t.Fatal("not admitted")
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.Stop(canceled); !errors.Is(err, ErrDrain) || c.State() != lifecycle.Draining {
		t.Fatalf("failed initial drain: %v", err)
	}
	if _, ok := c.Admit(); ok {
		t.Fatal("admitted during drain")
	}
	requireEvents(t, e, "check", "start:one", "start:two", "start:three")
	done()
	done()
	if err := c.Stop(canceled); err != nil || c.State() != lifecycle.Ended {
		t.Fatalf("failed cleanup: %v", err)
	}
	if err := c.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background()); !errors.Is(err, ErrState) {
		t.Fatalf("reopened: %v", err)
	}
	requireEvents(t, e, "check", "start:one", "start:two", "start:three", "close:three", "close:two", "close:one")
}

func TestRollbackFailuresAreScrubbedAndNeverSkipRemainingCleanup(t *testing.T) {
	var e []string
	a, s := plan(&e)
	secret := errors.New("private endpoint with token")
	s[0].Start = func(context.Context) error { e = append(e, "failed:three"); return secret }
	s[2].Close = func(context.Context) error { e = append(e, "badclose:two"); return secret }
	c := mustNew(t, a, s)
	err := c.Start(context.Background())
	if !errors.Is(err, ErrStart) || !errors.Is(err, ErrClose) || errors.Is(err, secret) || err.Error() != "startup failed\ncleanup failed" {
		t.Fatalf("unscrubbed result: %v", err)
	}
	requireEvents(t, e, "check", "start:one", "start:two", "failed:three", "badclose:two", "close:one")
	if c.State() != lifecycle.Ended {
		t.Fatal("failed state still ready")
	}
	if err := c.Stop(context.Background()); !errors.Is(err, ErrClose) {
		t.Fatalf("lost cleanup result: %v", err)
	}
}

func TestLateSuccessIsClosedWithoutOpeningAdmission(t *testing.T) {
	var e []string
	a, s := plan(&e)
	s[1].StartBudget = 5 * time.Millisecond
	s[1].Start = func(ctx context.Context) error { <-ctx.Done(); return nil }
	c := mustNew(t, a, s)
	if err := c.Start(context.Background()); !errors.Is(err, ErrStart) {
		t.Fatalf("late successful hook accepted: %v", err)
	}
	requireEvents(t, e, "check", "close:one")
	if _, ok := c.Admit(); ok {
		t.Fatal("admitted after late success")
	}
}

func TestPreflightCancellationPreventsStarting(t *testing.T) {
	var e []string
	a, s := plan(&e)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := mustNew(t, a, s)
	if err := c.Start(ctx); !errors.Is(err, ErrStart) || len(e) > 0 {
		t.Fatalf("preflight ran after cancellation: %v %v", err, e)
	}
}

func TestConcurrentStartupAndAdmission(t *testing.T) {
	var e []string
	a, s := plan(&e)
	entered, release := make(chan struct{}), make(chan struct{})
	a.Check = func(ctx context.Context) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	c := mustNew(t, a, s)
	result := make(chan error, 1)
	go func() { result <- c.Start(context.Background()) }()
	<-entered
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			if _, ok := c.Admit(); ok {
				t.Error("incomplete startup admitted")
			}
			if err := c.Start(context.Background()); !errors.Is(err, ErrState) {
				t.Errorf("parallel startup: %v", err)
			}
			if err := c.Stop(context.Background()); !errors.Is(err, ErrState) {
				t.Errorf("parallel stop: %v", err)
			}
		})
	}
	wg.Wait()
	close(release)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if err := c.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}
