package lifecycle

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestZeroValueAndIdleShutdown(t *testing.T) {
	var l Lifecycle
	if l.State() != NotReady {
		t.Fatalf("zero state = %v", l.State())
	}
	assertRejected(t, &l)
	done := l.BeginDrain()
	waitClosed(t, done)
	if l.State() != Ended || l.MarkReady() {
		t.Fatalf("idle shutdown did not end permanently: %v", l.State())
	}
	if l.BeginDrain() != done {
		t.Fatal("repeated shutdown returned a new completion channel")
	}
	assertRejected(t, &l)
}

func TestReadinessAndOutstandingWork(t *testing.T) {
	var l Lifecycle
	if !l.MarkReady() || !l.MarkReady() || l.State() != Ready {
		t.Fatal("readiness did not open admission idempotently")
	}
	first := mustAdmit(t, &l)
	second := mustAdmit(t, &l)
	done := l.BeginDrain()
	if l.State() != Draining || l.MarkReady() {
		t.Fatalf("new readiness during drain, state = %v", l.State())
	}
	if l.BeginDrain() != done {
		t.Fatal("drain did not return the original completion channel")
	}
	assertRejected(t, &l)
	first()
	first()
	assertOpen(t, done)
	second()
	second()
	waitClosed(t, done)
	if l.State() != Ended {
		t.Fatalf("final state = %v", l.State())
	}
	assertRejected(t, &l)
}

func TestDrainDeadlineDoesNotLoseWork(t *testing.T) {
	var l Lifecycle
	l.MarkReady()
	complete := mustAdmit(t, &l)
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if err := l.Drain(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Drain = %v, want deadline exceeded", err)
	}
	if l.State() != Draining {
		t.Fatalf("deadline falsely completed drain: %v", l.State())
	}
	assertRejected(t, &l)
	done := l.BeginDrain()
	assertOpen(t, done)
	complete()
	waitClosed(t, done)
	if err := l.Drain(ctx); err != nil {
		t.Fatalf("repeat Drain after completion = %v, want nil", err)
	}
}

func TestConcurrentAdmissionAndShutdown(t *testing.T) {
	const threads = 64
	var l Lifecycle
	l.MarkReady()
	work := mustAdmit(t, &l)
	start := make(chan struct{})
	joined := make(chan struct{})
	terminated := make(chan (<-chan struct{}), threads/2)
	var wg sync.WaitGroup
	for i := range threads {
		wg.Go(func() {
			<-start
			if i%2 == 0 {
				terminated <- l.BeginDrain()
				return
			}
			if complete, ok := l.Admit(); ok {
				complete()
				complete()
			}
		})
	}
	go func() { wg.Wait(); close(joined) }()
	close(start)
	waitClosed(t, joined)
	done := l.BeginDrain()
	close(terminated)
	for signal := range terminated {
		if signal != done {
			t.Fatal("concurrent shutdown calls got different signals")
		}
	}
	assertOpen(t, done)
	assertRejected(t, &l)
	wg.Go(work)
	wg.Go(work)
	waitClosed(t, done)
	wg.Wait()
	if state := l.State(); state != Ended {
		t.Fatalf("concurrent shutdown final state = %v", state)
	}
}

func mustAdmit(t *testing.T, l *Lifecycle) func() {
	t.Helper()
	complete, ok := l.Admit()
	if !ok || complete == nil {
		t.Fatal("work was not admitted")
	}
	return complete
}

func assertRejected(t *testing.T, l *Lifecycle) {
	t.Helper()
	complete, ok := l.Admit()
	if ok || complete != nil {
		t.Fatal("unexpected work admission")
	}
}

func assertOpen(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
		t.Fatal("signal closed while work remained")
	default:
	}
}

func waitClosed(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for completion")
	}
}
