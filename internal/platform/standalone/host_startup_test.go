package standalone

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/startup"
	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
)

// This test-only host owns a dispatcher loop and a literal IPv4 listener.
// 此测试专用节点持有一个分发循环和字面量 IPv4 监听器。
type testStartupHost struct {
	coordinator                       *startup.Coordinator
	listener                          net.Listener
	server                            *http.Server
	workerStop, workerDone, serveDone chan struct{}
	workQueued                        chan chan struct{}
	dispatched                        atomic.Int32
}

func newTestStartupHost(t *testing.T, endpoint string, check func(context.Context) error) *testStartupHost {
	t.Helper()
	h := &testStartupHost{workerStop: make(chan struct{}), workerDone: make(chan struct{}), serveDone: make(chan struct{}),
		workQueued: make(chan chan struct{})}
	h.server = &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		done, admitted := h.coordinator.Admit()
		if !admitted {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		defer done()
		if r.URL.Path == "/work" {
			workRelease := make(chan struct{})
			select {
			case h.workQueued <- workRelease:
			case <-r.Context().Done():
				return
			}
			select {
			case <-workRelease:
			case <-r.Context().Done():
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})}
	var err error
	h.coordinator, err = startup.New(startup.Approval{
		Required: []string{"dispatcher", "listener"}, Check: check, CheckBudget: time.Second,
		StartupBudget: 4 * time.Second, DrainBudget: time.Second, CleanupBudget: 3 * time.Second,
	}, []startup.Step{
		{Name: "dispatcher", Start: func(context.Context) error {
			go func() {
				defer close(h.workerDone)
				for {
					select {
					case reply := <-h.workQueued:
						h.dispatched.Add(1)
						close(reply)
					case <-h.workerStop:
						return
					}
				}
			}()
			return nil
		}, Close: func(ctx context.Context) error {
			close(h.workerStop)
			select {
			case <-h.workerDone:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}, StartBudget: time.Second, CloseBudget: time.Second},
		{Name: "listener", Start: func(ctx context.Context) error {
			l, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", endpoint)
			if err != nil {
				return err
			}
			h.listener = l
			go func() { defer close(h.serveDone); _ = h.server.Serve(l) }()
			return nil
		}, Close: func(ctx context.Context) error {
			err := h.server.Shutdown(ctx)
			_ = h.listener.Close()
			if err != nil {
				_ = h.server.Close()
			}
			select {
			case <-h.serveDone:
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		}, StartBudget: time.Second, CloseBudget: time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func channelClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func TestLoopbackBindFailureRollsBackStartedDispatcher(t *testing.T) {
	occupied, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	h := newTestStartupHost(t, occupied.Addr().String(), func(context.Context) error { return nil })
	err = h.coordinator.Start(t.Context())
	if err != startup.ErrStart || h.listener != nil || !channelClosed(h.workerDone) ||
		channelClosed(h.serveDone) || h.coordinator.State() != lifecycle.Ended {
		t.Fatalf("bind failure did not fail closed and reverse startup: %v", err)
	}
}

func TestCanceledPreflightNeverStartsOwnedDependencies(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	h := newTestStartupHost(t, "127.0.0.1:0", func(context.Context) error { cancel(); return nil })
	err := h.coordinator.Start(ctx)
	if err != startup.ErrStart || h.listener != nil || channelClosed(h.workerStop) || h.coordinator.State() != lifecycle.Ended {
		t.Fatalf("canceled preflight opened dependencies: %v", err)
	}
}

func TestLoopbackHostAdmissionAndBoundedDrain(t *testing.T) {
	h := newTestStartupHost(t, "127.0.0.1:0", func(context.Context) error { return nil })
	if _, ok := h.coordinator.Admit(); ok {
		t.Fatal("admitted before cutover")
	}
	if err := h.coordinator.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.coordinator.Stop(context.Background()) })
	transport := &http.Transport{Proxy: nil}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: time.Second}
	get := func(path string) int {
		t.Helper()
		res, err := client.Get("http://" + h.listener.Addr().String() + path)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		return res.StatusCode
	}
	if code := get("/work"); code != http.StatusNoContent || h.dispatched.Load() != 1 {
		t.Fatalf("actual accept and dispatch: %d", code)
	}
	release, ok := h.coordinator.Admit()
	if !ok {
		t.Fatal("could not reserve drain fixture work")
	}
	defer release()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := h.coordinator.Stop(canceled); !errors.Is(err, startup.ErrDrain) {
		t.Fatalf("canceled drain: %v", err)
	}
	if code := get("/"); code != http.StatusServiceUnavailable || channelClosed(h.workerDone) {
		t.Fatalf("drain prematurely admitted or closed: %d", code)
	}
	release()
	if err := h.coordinator.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !channelClosed(h.serveDone) || !channelClosed(h.workerDone) || h.coordinator.State() != lifecycle.Ended {
		t.Fatal("owned resources were not fully closed")
	}
}
