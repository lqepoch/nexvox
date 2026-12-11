package gamelift

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/amazon-gamelift/amazon-gamelift-servers-go-server-sdk/v5/model"
	"github.com/amazon-gamelift/amazon-gamelift-servers-go-server-sdk/v5/server"

	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
)

func TestNativeEndingBoundaryRemainsClosedWithoutConcurrentDestroy(t *testing.T) {
	var life lifecycle.Lifecycle
	registered := make(chan server.ProcessParameters, 1)
	started := make(chan string, 2)
	ending := make(chan struct{}, 1)
	destroyed := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	cfg := testConfig()
	cfg.StartSession = func(ctx context.Context, session model.GameSession) error {
		started <- session.GameSessionID
		<-ctx.Done()
		return ctx.Err()
	}
	providerFailure := errors.New("synthetic vendor shutdown detail")
	sdk := &fakeSDK{
		ready: func(p server.ProcessParameters) error {
			registered <- p
			p.OnStartGameSession(model.GameSession{GameSessionID: "initial"})
			return nil
		},
		ending: func() error {
			ending <- struct{}{}
			<-release
			return providerFailure
		},
		destroy: func() error {
			destroyed <- struct{}{}
			return nil
		},
	}
	run := runtime(t, sdk, &life, cfg)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- run.Run(ctx) }()
	callbacks := recv(t, registered)
	if recv(t, started) != "initial" {
		t.Fatal("initial readiness did not admit the game session")
	}
	callbacks.OnProcessTerminate()
	recv(t, ending)

	// Local cancellation cannot cancel the SDK method. Late agent callbacks
	// must still be ignored while ProcessEnding owns native teardown.
	// 本地取消无法中止 SDK 方法。ProcessEnding 执行原生清理时，仍须忽略迟到的代理回调。
	cancel()
	run.SetDependenciesHealthy(true)
	var group sync.WaitGroup
	for range 12 {
		group.Go(func() {
			callbacks.OnProcessTerminate()
			callbacks.OnStartGameSession(model.GameSession{GameSessionID: "late"})
			if callbacks.OnHealthCheck() {
				t.Error("late health callback reported ready during native ending")
			}
		})
	}
	group.Wait()
	if life.State() != lifecycle.Ended {
		t.Fatal("local lifecycle was not ended while waiting on native acknowledgment")
	}
	if complete, ok := life.Admit(); ok {
		complete()
		t.Fatal("late callbacks reopened local admission")
	}
	select {
	case <-destroyed:
		t.Fatal("Destroy ran concurrently with ProcessEnding")
	case <-result:
		t.Fatal("Run returned before ProcessEnding finished")
	default:
	}
	unblock()
	err := recv(t, result)
	recv(t, destroyed)
	if !errors.Is(err, ErrEnding) || errors.Is(err, ErrSession) || strings.Contains(err.Error(), providerFailure.Error()) {
		t.Fatalf("native failure was not sanitized or callback was processed: %v", err)
	}
	if len(started) != 0 {
		t.Fatal("late callback started another session")
	}
	expectCalls(t, sdk, "InitSDK", "ProcessReady", "ProcessEnding", "Destroy")
}
