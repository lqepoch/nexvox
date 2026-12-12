package gamelift

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/amazon-gamelift/amazon-gamelift-servers-go-server-sdk/v5/model"
	"github.com/amazon-gamelift/amazon-gamelift-servers-go-server-sdk/v5/server"

	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
)

type fakeSDK struct {
	calls   []string
	init    func() error
	ready   func(server.ProcessParameters) error
	ending  func() error
	destroy func() error
}

func (s *fakeSDK) InitSDK() error {
	s.calls = append(s.calls, "InitSDK")
	if s.init != nil {
		return s.init()
	}
	return nil
}

func (s *fakeSDK) ProcessReady(p server.ProcessParameters) error {
	s.calls = append(s.calls, "ProcessReady")
	if s.ready != nil {
		return s.ready(p)
	}
	return nil
}

func (s *fakeSDK) ProcessEnding() error {
	s.calls = append(s.calls, "ProcessEnding")
	if s.ending != nil {
		return s.ending()
	}
	return nil
}

func (s *fakeSDK) Destroy() error {
	s.calls = append(s.calls, "Destroy")
	if s.destroy != nil {
		return s.destroy()
	}
	return nil
}

func testConfig() Config {
	return Config{Port: 24423, DrainTimeout: time.Second, StartSession: func(context.Context, model.GameSession) error { return nil }}
}

func runtime(t *testing.T, sdk ServerSDK, l *lifecycle.Lifecycle, cfg Config) *Runtime {
	t.Helper()
	r, err := NewRuntime(sdk, l, cfg)
	if err != nil {
		t.Fatal(err)
	}
	r.SetDependenciesHealthy(true)
	return r
}

func recv[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for fake lifecycle event")
		var zero T
		return zero
	}
}

func expectCalls(t *testing.T, sdk *fakeSDK, want ...string) {
	t.Helper()
	if !slices.Equal(sdk.calls, want) {
		t.Fatalf("SDK calls = %v, want %v", sdk.calls, want)
	}
}

func TestRegistrationHealthSessionAndDrain(t *testing.T) {
	var l lifecycle.Lifecycle
	registered := make(chan server.ProcessParameters, 1)
	started := make(chan model.GameSession, 2)
	ending := make(chan struct{}, 1)
	cfg := testConfig()
	cfg.StartSession = func(ctx context.Context, session model.GameSession) error {
		started <- session
		return ctx.Err()
	}
	sdk := &fakeSDK{
		ready: func(p server.ProcessParameters) error {
			if p.Port != cfg.Port || p.OnHealthCheck() || l.State() != lifecycle.NotReady {
				t.Error("not-ready node registered with invalid port or positive health")
			}
			p.OnStartGameSession(model.GameSession{GameSessionID: "synthetic-session"})
			p.OnStartGameSession(model.GameSession{GameSessionID: "synthetic-session"})
			registered <- p
			return nil
		},
		ending: func() error {
			ending <- struct{}{}
			return nil
		},
	}
	r := runtime(t, sdk, &l, cfg)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- r.Run(ctx) }()
	params := recv(t, registered)
	session := recv(t, started)
	if session.GameSessionID != "synthetic-session" || !params.OnHealthCheck() {
		t.Fatal("session was not handed off to a ready, healthy runtime")
	}
	r.SetDependenciesHealthy(false)
	if params.OnHealthCheck() {
		t.Fatal("unhealthy dependency was not reflected in GameLift health")
	}
	r.SetDependenciesHealthy(true)
	if !params.OnHealthCheck() {
		t.Fatal("recovered dependency was not reflected in GameLift health")
	}
	complete, ok := l.Admit()
	if !ok {
		t.Fatal("ready lifecycle rejected local work")
	}
	defer complete()
	var group sync.WaitGroup
	for range 16 {
		group.Go(params.OnProcessTerminate)
	}
	group.Wait()
	if _, ok := l.Admit(); ok || params.OnHealthCheck() || l.State() != lifecycle.Draining {
		t.Fatal("termination did not close admission and health immediately")
	}
	select {
	case <-ending:
		t.Fatal("GameLift ending sent before drain completion")
	default:
	}
	complete()
	if err := recv(t, result); err != nil {
		t.Fatal(err)
	}
	if l.State() != lifecycle.Ended || len(started) != 0 {
		t.Fatal("did not end cleanly or replay started a second session")
	}
	expectCalls(t, sdk, "InitSDK", "ProcessReady", "ProcessEnding", "Destroy")
	if err := r.Run(t.Context()); !errors.Is(err, ErrRunOnce) {
		t.Fatalf("second run = %v", err)
	}
}

func TestTerminationDuringRegistrationNeverOpensAdmission(t *testing.T) {
	var l lifecycle.Lifecycle
	cfg := testConfig()
	cfg.StartSession = func(context.Context, model.GameSession) error {
		t.Error("started a game session after termination")
		return nil
	}
	sdk := &fakeSDK{ready: func(p server.ProcessParameters) error {
		p.OnStartGameSession(model.GameSession{GameSessionID: "queued"})
		p.OnProcessTerminate()
		if p.OnHealthCheck() {
			t.Error("terminated callback was reported healthy")
		}
		return nil
	}}
	if err := runtime(t, sdk, &l, cfg).Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if l.State() != lifecycle.Ended {
		t.Fatal("termination did not remain terminal")
	}
	expectCalls(t, sdk, "InitSDK", "ProcessReady", "ProcessEnding", "Destroy")
}

func TestDrainTimeoutStillNotifiesEnding(t *testing.T) {
	var l lifecycle.Lifecycle
	started := make(chan server.ProcessParameters, 1)
	params := make(chan server.ProcessParameters, 1)
	cfg := testConfig()
	cfg.DrainTimeout = 20 * time.Millisecond
	cfg.StartSession = func(context.Context, model.GameSession) error {
		started <- <-params
		return nil
	}
	sdk := &fakeSDK{ready: func(p server.ProcessParameters) error {
		params <- p
		p.OnStartGameSession(model.GameSession{GameSessionID: "session"})
		return nil
	}}
	r := runtime(t, sdk, &l, cfg)
	result := make(chan error, 1)
	go func() { result <- r.Run(t.Context()) }()
	callbacks := recv(t, started)
	finish, ok := l.Admit()
	if !ok {
		t.Fatal("ready lifecycle rejected local work")
	}
	defer finish()
	callbacks.OnProcessTerminate()
	if err := recv(t, result); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain result = %v", err)
	}
	expectCalls(t, sdk, "InitSDK", "ProcessReady", "ProcessEnding", "Destroy")
	if l.State() != lifecycle.Draining || callbacks.OnHealthCheck() {
		t.Fatal("timed-out work was falsely completed")
	}
}

func TestTerminationCancelsSessionHandler(t *testing.T) {
	var l lifecycle.Lifecycle
	params := make(chan server.ProcessParameters, 1)
	started := make(chan struct{}, 1)
	cfg := testConfig()
	cfg.StartSession = func(ctx context.Context, _ model.GameSession) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	sdk := &fakeSDK{ready: func(p server.ProcessParameters) error {
		params <- p
		p.OnStartGameSession(model.GameSession{GameSessionID: "session"})
		return nil
	}}
	r := runtime(t, sdk, &l, cfg)
	result := make(chan error, 1)
	go func() { result <- r.Run(t.Context()) }()
	p := recv(t, params)
	recv(t, started)
	p.OnProcessTerminate()
	if err := recv(t, result); err != nil {
		t.Fatal(err)
	}
	expectCalls(t, sdk, "InitSDK", "ProcessReady", "ProcessEnding", "Destroy")
}

func TestFailurePathsAndValidation(t *testing.T) {
	provider := errors.New("private provider response")
	t.Run("init error", func(t *testing.T) {
		var l lifecycle.Lifecycle
		sdk := &fakeSDK{init: func() error { return provider }}
		err := runtime(t, sdk, &l, testConfig()).Run(t.Context())
		if !errors.Is(err, ErrInit) || strings.Contains(err.Error(), provider.Error()) || l.State() != lifecycle.Ended {
			t.Fatalf("failed init = %v, %v", err, l.State())
		}
		expectCalls(t, sdk, "InitSDK", "Destroy")
	})
	t.Run("ambiguous readiness and teardown errors", func(t *testing.T) {
		var l lifecycle.Lifecycle
		sdk := &fakeSDK{
			ready:   func(server.ProcessParameters) error { return provider },
			ending:  func() error { return provider },
			destroy: func() error { return provider },
		}
		err := runtime(t, sdk, &l, testConfig()).Run(t.Context())
		if !errors.Is(err, ErrReady) || !errors.Is(err, ErrEnding) || !errors.Is(err, ErrDestroy) ||
			strings.Contains(err.Error(), provider.Error()) || l.State() != lifecycle.Ended {
			t.Fatalf("registration/cleanup failure = %v, %v", err, l.State())
		}
		expectCalls(t, sdk, "InitSDK", "ProcessReady", "ProcessEnding", "Destroy")
	})
	t.Run("session error", func(t *testing.T) {
		var l lifecycle.Lifecycle
		cfg := testConfig()
		cfg.StartSession = func(context.Context, model.GameSession) error { return provider }
		sdk := &fakeSDK{ready: func(p server.ProcessParameters) error {
			p.OnStartGameSession(model.GameSession{GameSessionID: "session"})
			return nil
		}}
		err := runtime(t, sdk, &l, cfg).Run(t.Context())
		if !errors.Is(err, ErrSession) || strings.Contains(err.Error(), provider.Error()) {
			t.Fatalf("session error = %v", err)
		}
		expectCalls(t, sdk, "InitSDK", "ProcessReady", "ProcessEnding", "Destroy")
	})
	t.Run("reject unconfigured or unhealthy without SDK calls", func(t *testing.T) {
		var l lifecycle.Lifecycle
		sdk := &fakeSDK{}
		cfg := testConfig()
		for _, bad := range []Config{
			{},
			{Port: 0, DrainTimeout: cfg.DrainTimeout, StartSession: cfg.StartSession},
			{Port: 65536, DrainTimeout: cfg.DrainTimeout, StartSession: cfg.StartSession},
			{Port: cfg.Port, DrainTimeout: maxDrainTimeout + 1, StartSession: cfg.StartSession},
			{Port: cfg.Port, DrainTimeout: cfg.DrainTimeout},
		} {
			if _, err := NewRuntime(sdk, &l, bad); !errors.Is(err, ErrConfig) {
				t.Fatalf("invalid configuration accepted: %+v", bad)
			}
		}
		r, err := NewRuntime(sdk, &l, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Run(t.Context()); !errors.Is(err, ErrUnhealthy) {
			t.Fatalf("unhealthy runtime = %v", err)
		}
		if _, err := NewRuntime(sdk, &l, cfg); !errors.Is(err, ErrConfig) {
			t.Fatal("former lifecycle was accepted")
		}
		expectCalls(t, sdk)
	})
	t.Run("managed EC2 construction is inert", func(t *testing.T) {
		var l lifecycle.Lifecycle
		if _, err := NewManagedEC2(&l, testConfig()); err != nil || l.State() != lifecycle.NotReady || nativeStarted.Load() {
			t.Fatalf("constructor unexpectedly initialized native SDK: %v", err)
		}
	})
}

func TestUnexpectedGameSessionFailsClosed(t *testing.T) {
	for _, second := range []string{"", "unexpected"} {
		t.Run("second="+second, func(t *testing.T) {
			var l lifecycle.Lifecycle
			cfg := testConfig()
			cfg.StartSession = func(context.Context, model.GameSession) error {
				t.Error("unexpected session callback admitted work")
				return nil
			}
			sdk := &fakeSDK{ready: func(p server.ProcessParameters) error {
				p.OnStartGameSession(model.GameSession{GameSessionID: "first"})
				p.OnStartGameSession(model.GameSession{GameSessionID: second})
				return nil
			}}
			err := runtime(t, sdk, &l, cfg).Run(t.Context())
			if !errors.Is(err, ErrSession) || l.State() != lifecycle.Ended {
				t.Fatalf("unexpected session = %v, state = %v", err, l.State())
			}
			expectCalls(t, sdk, "InitSDK", "ProcessReady", "ProcessEnding", "Destroy")
		})
	}
}

func TestCancellationAndDependencyLossDuringStartup(t *testing.T) {
	t.Run("already canceled", func(t *testing.T) {
		var l lifecycle.Lifecycle
		sdk := &fakeSDK{}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := runtime(t, sdk, &l, testConfig()).Run(ctx); !errors.Is(err, context.Canceled) || l.State() != lifecycle.Ended {
			t.Fatalf("canceled run = %v, state = %v", err, l.State())
		}
		expectCalls(t, sdk)
	})
	t.Run("canceled in InitSDK", func(t *testing.T) {
		var l lifecycle.Lifecycle
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		sdk := &fakeSDK{init: func() error { cancel(); return nil }}
		if err := runtime(t, sdk, &l, testConfig()).Run(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled initialization = %v", err)
		}
		expectCalls(t, sdk, "InitSDK", "Destroy")
	})
	t.Run("unhealthy when game callback arrives", func(t *testing.T) {
		var l lifecycle.Lifecycle
		var r *Runtime
		sdk := &fakeSDK{ready: func(p server.ProcessParameters) error {
			r.SetDependenciesHealthy(false)
			p.OnStartGameSession(model.GameSession{GameSessionID: "session"})
			return nil
		}}
		r = runtime(t, sdk, &l, testConfig())
		if err := r.Run(t.Context()); !errors.Is(err, ErrUnhealthy) {
			t.Fatalf("unhealthy game callback = %v", err)
		}
		expectCalls(t, sdk, "InitSDK", "ProcessReady", "ProcessEnding", "Destroy")
	})
}
