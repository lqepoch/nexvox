package centrifuge

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

type failingStartupBroker struct {
	upstream.Broker
	err error
}

func (b failingStartupBroker) RegisterBrokerEventHandler(upstream.BrokerEventHandler) error {
	return b.err
}

func TestBrokerAttachmentFailure(t *testing.T) {
	wantErr := errors.New("fixture broker error")
	for _, phase := range []string{"attachment", "startup", "missing cleanup"} {
		t.Run(phase, func(t *testing.T) {
			releases := 0
			conn, err := New(Config{
				Authenticate: trustedFixture,
				AttachBroker: func(node *upstream.Node) (func(), error) {
					release := func() { releases++ }
					switch phase {
					case "attachment":
						return release, wantErr
					case "startup":
						node.SetBroker(failingStartupBroker{err: wantErr})
						return release, nil
					default:
						return nil, nil
					}
				},
			})
			if conn != nil || err == nil {
				t.Fatal("failed attachment skipped broker and still started")
			}
			if phase == "missing cleanup" {
				return
			}
			if !errors.Is(err, wantErr) || releases != 1 {
				t.Fatalf("error=%v releases=%d; expected startup error and exactly one release", err, releases)
			}
		})
	}
}

func TestBrokerAttachmentConcurrentShutdown(t *testing.T) {
	var releases atomic.Int32
	a, err := New(Config{
		Authenticate: trustedFixture,
		AttachBroker: func(node *upstream.Node) (func(), error) {
			return func() {
				select {
				case <-node.NotifyShutdown():
					releases.Add(1)
				default:
					t.Error("broker released before shutdown commenced")
				}
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var calls sync.WaitGroup
	for range 10 {
		calls.Go(func() {
			if err := a.Shutdown(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	calls.Wait()
	if got := releases.Load(); got != 1 {
		t.Errorf("expected exactly one release, got %d", got)
	}
	request := httptest.NewRequest(http.MethodGet, "/connection/websocket", nil)
	response := httptest.NewRecorder()
	a.ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable {
		t.Errorf("unexpected transport status after cleanup: %d", response.Code)
	}
	if err := a.Publish(t.Context(), channel.WorldChannelKey{}, []byte(`{}`)); !errors.Is(err, errDraining) {
		t.Errorf("unexpected publish error after cleanup: %v", err)
	}
}
