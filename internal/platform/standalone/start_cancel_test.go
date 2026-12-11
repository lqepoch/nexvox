package standalone

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
)

func TestStandaloneCancellationDuringConstructionClosesOwnedResources(t *testing.T) {
	reservation, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reservation.Addr().String()
	if err := reservation.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var acquired, released atomic.Int32
	s, err := Start(ctx, Config{ListenAddress: address, DrainTimeout: time.Second}, centrifuge.Config{
		Authenticate: func(context.Context, string) (centrifuge.Subject, error) {
			return centrifuge.Subject{}, errors.New("fixture never admits")
		},
		// This dependency hook is a synchronous construction barrier; no external
		// broker is attached. Cancel after listener acquisition but before cutover.
		// 此依赖钩子是同步构造栅栏，不连接外部中间件。监听套接字已取得、切换尚未进行时取消。
		AttachBroker: func(*upstream.Node) (func(), error) {
			acquired.Add(1)
			cancel()
			return func() { released.Add(1) }, nil
		},
	})
	if s != nil {
		_ = s.Wait()
		t.Fatalf("startup returned an application handle after construction was canceled: %v", err)
	}
	if !errors.Is(err, context.Canceled) || acquired.Load() != 1 || released.Load() != 1 {
		t.Fatalf("startup did not finish its rollback: %v acquire=%d release=%d", err, acquired.Load(), released.Load())
	}
	listener, err := net.Listen("tcp4", address)
	if err != nil {
		t.Fatalf("startup retained its listener after rollback: %v", err)
	}
	_ = listener.Close()
}
