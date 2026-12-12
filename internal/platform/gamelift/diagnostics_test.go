package gamelift

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/amazon-gamelift/amazon-gamelift-servers-go-server-sdk/v5/model"
	"github.com/amazon-gamelift/amazon-gamelift-servers-go-server-sdk/v5/server"

	"github.com/lqepoch/nexvox/internal/observability/logging"
	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
)

func TestRuntimeOffersOnlyOwnedTypedLifecycleDiagnostics(t *testing.T) {
	for _, mode := range []string{"normal", "Off", "provider-failure", "termination-during-registration", "pre-canceled", "drain-budget"} {
		t.Run(mode, func(t *testing.T) {
			var sink bytes.Buffer
			level := logging.Full
			if mode == "Off" {
				level = logging.Off
			}
			logger, err := logging.New(logging.Config{Level: level}, &sink)
			if err != nil {
				t.Fatal(err)
			}
			pump, err := logging.NewPump(logger, 8)
			if err != nil {
				t.Fatal(err)
			}
			// Release the test-owned worker even if a fixture assertion fails.
			// 即使夹具断言失败，也释放测试持有的工作协程。
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				_ = pump.Shutdown(ctx)
			}()
			cfg := testConfig()
			cfg.Diagnostics = pump
			if mode == "drain-budget" {
				cfg.DrainTimeout = 25 * time.Millisecond
			}
			var life lifecycle.Lifecycle
			registered := make(chan server.ProcessParameters, 1)
			started := make(chan struct{}, 1)
			const private = "synthetic-provider-debug-token-with-url"
			cfg.StartSession = func(_ context.Context, _ model.GameSession) error { started <- struct{}{}; return nil }
			sdk := &fakeSDK{
				ready: func(p server.ProcessParameters) error {
					for range 20 {
						if p.OnHealthCheck() {
							t.Error("healthy before admitted")
						}
					}
					switch mode {
					case "provider-failure":
						return errors.New(private)
					case "termination-during-registration":
						p.OnProcessTerminate()
					default:
						p.OnStartGameSession(model.GameSession{GameSessionID: private})
						registered <- p
					}
					return nil
				},
			}
			if mode == "provider-failure" {
				sdk.ending = func() error { return errors.New(private) }
				sdk.destroy = func() error { return errors.New(private) }
			}
			r := runtime(t, sdk, &life, cfg)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if mode == "pre-canceled" {
				cancel()
			}
			done := make(chan error, 1)
			go func() { done <- r.Run(ctx) }()
			if mode == "normal" || mode == "Off" || mode == "drain-budget" {
				p := recv(t, registered)
				recv(t, started)
				for range 20 {
					if !p.OnHealthCheck() {
						t.Fatal("ready runtime went unhealthy")
					}
				}
				if mode == "drain-budget" {
					release, ok := life.Admit()
					if !ok {
						t.Fatal("could not start bounded fixture work")
					}
					defer release()
				}
				for range 20 {
					p.OnProcessTerminate()
				}
			}
			result := recv(t, done)
			switch mode {
			case "provider-failure":
				for _, want := range []error{ErrReady, ErrEnding, ErrDestroy} {
					if !errors.Is(result, want) {
						t.Fatalf("lost controlled failure: %v", result)
					}
				}
				if strings.Contains(result.Error(), private) {
					t.Fatal("raw provider error escaped")
				}
			case "drain-budget":
				if !errors.Is(result, context.DeadlineExceeded) {
					t.Fatal("changed local drain deadline outcome")
				}
			case "pre-canceled":
				if !errors.Is(result, context.Canceled) {
					t.Fatal("changed cancellation outcome")
				}
				expectCalls(t, sdk)
			default:
				if result != nil {
					t.Fatal(result)
				}
			}
			if mode != "pre-canceled" {
				expectCalls(t, sdk, "InitSDK", "ProcessReady", "ProcessEnding", "Destroy")
			}
			if err := r.Run(t.Context()); !errors.Is(err, ErrRunOnce) {
				t.Fatal("second run not rejected")
			}
			drain, stop := context.WithTimeout(t.Context(), time.Second)
			defer stop()
			if err := pump.Shutdown(drain); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(sink.String(), private) {
				t.Fatal("diagnostics printed private provider or session data")
			}
			var got []string
			dec := json.NewDecoder(&sink)
			for {
				var event struct {
					Module   string `json:"component"`
					Severity string `json:"severity"`
					Code     string `json:"event"`
					Reason   string `json:"reason"`
				}
				err := dec.Decode(&event)
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, event.Module+"/"+event.Severity+"/"+event.Code+"/"+event.Reason)
			}
			var want []string
			switch mode {
			case "normal":
				want = []string{"platform/info/module_started/", "platform/info/module_stopped/"}
			case "provider-failure":
				want = []string{"platform/error/dependency_unavailable/dependency_failed"}
			case "drain-budget":
				want = []string{"platform/info/module_started/", "platform/error/dependency_unavailable/budget_exceeded"}
			}
			if !slices.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
}

func TestRuntimeCleanupPanicDoesNotLogCleanStopOrRecover(t *testing.T) {
	var sink bytes.Buffer
	logger, err := logging.New(logging.Config{Level: logging.Full}, &sink)
	if err != nil {
		t.Fatal(err)
	}
	pump, err := logging.NewPump(logger, 8)
	if err != nil {
		t.Fatal(err)
	}
	drain, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	defer func() { _ = pump.Shutdown(drain) }()
	var life lifecycle.Lifecycle
	cfg := testConfig()
	cfg.Diagnostics = pump
	wantPanic := errors.New("synthetic cleanup panic")
	var registered server.ProcessParameters
	cfg.StartSession = func(_ context.Context, _ model.GameSession) error {
		if !registered.OnHealthCheck() {
			t.Fatal("fixture never became ready")
		}
		registered.OnProcessTerminate()
		return nil
	}
	sdk := &fakeSDK{
		ready: func(p server.ProcessParameters) error {
			registered = p
			p.OnStartGameSession(model.GameSession{GameSessionID: "synthetic-clean-ready"})
			return nil
		},
		destroy: func() error { panic(wantPanic) },
	}
	r := runtime(t, sdk, &life, cfg)
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = r.Run(t.Context())
	}()
	if recovered != wantPanic {
		t.Fatal("runtime swallowed or replaced the original cleanup panic")
	}
	expectCalls(t, sdk, "InitSDK", "ProcessReady", "ProcessEnding", "Destroy")
	if err := pump.Shutdown(drain); err != nil {
		t.Fatal(err)
	}
	payload := sink.String()
	if strings.Count(payload, "\n") != 1 || !strings.Contains(payload, `"event":"module_started"`) ||
		strings.Contains(payload, "module_stopped") || strings.Contains(payload, wantPanic.Error()) {
		t.Fatal("cleanup panic caused false terminal diagnostic or raw output")
	}
}
