package transporthost

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
)

func TestOwnedDrainClosesAdmissionAndUsesOneFreshDeadline(t *testing.T) {
	var phase lifecycle.Lifecycle
	phase.MarkReady()
	finish, ok := phase.Admit()
	if !ok {
		t.Fatal("initial command was not admitted")
	}
	defer finish()
	owner, cancel := context.WithCancel(t.Context())
	cancel()
	signaled := make(chan struct{})
	workerWaiting := make(chan struct{})
	deadlineFromApp := make(chan time.Time, 1)
	host, err := Start(&http.Server{}, listen(t), func(ctx context.Context) error {
		select {
		case <-signaled:
		default:
			return errors.New("application closed before workers were signaled")
		}
		deadline, ok := ctx.Deadline()
		if !ok || ctx.Err() != nil {
			return errors.New("application did not receive a fresh bounded context")
		}
		deadlineFromApp <- deadline
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- host.DrainOwned(owner, &phase, 2*time.Second, func() {
			close(signaled)
		}, func(ctx context.Context) error {
			close(workerWaiting)
			deadline, ok := ctx.Deadline()
			select {
			case other := <-deadlineFromApp:
				if !ok || !deadline.Equal(other) || ctx.Err() != nil {
					return errors.New("worker wait did not receive the application's deadline")
				}
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	receive(t, workerWaiting)
	if release, accepted := phase.Admit(); accepted {
		release()
		t.Fatal("new command admitted while draining")
	}
	select {
	case err := <-done:
		t.Fatalf("drain returned before admitted command finished: %v", err)
	default:
	}
	finish()
	if err := receive(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestOwnedDrainTimeoutDoesNotReleaseActiveCommand(t *testing.T) {
	var phase lifecycle.Lifecycle
	phase.MarkReady()
	finish, ok := phase.Admit()
	if !ok {
		t.Fatal("initial command was not admitted")
	}
	defer finish()
	host, err := Start(&http.Server{}, listen(t), func(context.Context) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := host.DrainOwned(t.Context(), &phase, 100*time.Millisecond, func() {},
		func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected a bounded shutdown: %v", err)
	}
	if phase.State() != lifecycle.Draining {
		t.Fatal("timeout released outstanding command")
	}
	finish()
	if phase.State() != lifecycle.Ended {
		t.Fatal("command did not finish the drain after timeout")
	}
}
