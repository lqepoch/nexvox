package standalone

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/startup"
	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
)

func TestUnexpectedLoopbackServeExitSupervisesActualDrain(t *testing.T) {
	for _, ownerStops := range []bool{false, true} {
		name := "unexpected-exit"
		if ownerStops {
			name = "owner-cancellation"
		}
		t.Run(name, func(t *testing.T) {
			check := func(context.Context) error { return nil }
			h := newTestStartupHost(t, "127.0.0.1:0", check)
			if err := h.coordinator.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			release, ok := h.coordinator.Admit()
			if !ok {
				t.Fatal("fixture admission failed")
			}
			defer release()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- h.coordinator.Supervise(ctx, h.serveDone) }()
			if ownerStops {
				cancel()
			} else if err := h.listener.Close(); err != nil {
				t.Fatal(err)
			}
			deadline := time.NewTimer(800 * time.Millisecond)
			defer deadline.Stop()
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
			for h.coordinator.State() != lifecycle.Draining {
				select {
				case err := <-result:
					t.Fatalf("stopped before pending work drained: %v", err)
				case <-deadline.C:
					t.Fatal("real exit/cancel did not close admission")
				case <-tick.C:
				}
			}
			if _, ok := h.coordinator.Admit(); ok || channelClosed(h.workerDone) {
				t.Fatal("admission or worker drain violated")
			}
			release()
			select {
			case err := <-result:
				if ownerStops && err != nil || !ownerStops && !errors.Is(err, startup.ErrDependencyExited) {
					t.Fatalf("supervision result: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("supervised stop timed out")
			}
			if !channelClosed(h.workerDone) || !channelClosed(h.serveDone) || h.coordinator.State() != lifecycle.Ended {
				t.Fatal("supervised cleanup incomplete")
			}
		})
	}
}
