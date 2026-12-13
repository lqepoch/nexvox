package transporthost

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
)

func TestIngressAdmissionSeparatesCommandAndUpgradeDrain(t *testing.T) {
	for _, upgraded := range []bool{false, true} {
		var phase lifecycle.Lifecycle
		owner, cancel := context.WithCancel(t.Context())
		defer cancel()
		gate, err := NewIngressAdmission(owner, &phase, func(w http.ResponseWriter) { w.WriteHeader(http.StatusServiceUnavailable) })
		if err != nil {
			t.Fatal(err)
		}
		entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
		canceled := make(chan bool, 1)
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(entered)
			<-release
			canceled <- r.Context().Err() != nil
			w.WriteHeader(http.StatusAccepted)
		})
		var wrapped http.Handler = gate.Command(handler)
		if upgraded {
			wrapped = gate.Upgrade(handler)
		}
		req := httptest.NewRequest(http.MethodGet, "/owned", nil)
		before := httptest.NewRecorder()
		wrapped.ServeHTTP(before, req)
		if before.Code != http.StatusServiceUnavailable || !phase.MarkReady() {
			t.Fatal("ingress opened before ready or failed to start")
		}
		go func() {
			defer close(finished)
			wrapped.ServeHTTP(httptest.NewRecorder(), req)
		}()
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("ready ingress did not enter the handler")
		}
		cancel()
		after := httptest.NewRecorder()
		wrapped.ServeHTTP(after, req)
		done := phase.BeginDrain()
		select {
		case <-done:
			if !upgraded {
				t.Error("command lease finished before its handler")
			}
		default:
			if upgraded {
				t.Error("upgraded socket retained an HTTP command lease")
			}
		}
		close(release)
		select {
		case <-finished:
		case <-time.After(time.Second):
			t.Fatal("admitted handler did not finish")
		}
		if after.Code != http.StatusServiceUnavailable || <-canceled {
			t.Fatal("canceled owner admitted new work or changed the existing request context")
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("drain did not complete")
		}
	}
}

func TestAuthorityAdmissionCancelsWorkButWaitsForItsCompletion(t *testing.T) {
	var phase lifecycle.Lifecycle
	owner, cancel := context.WithCancel(t.Context())
	defer cancel()
	gate, err := NewIngressAdmission(owner, &phase, func(w http.ResponseWriter) { w.WriteHeader(http.StatusServiceUnavailable) })
	if err != nil || !phase.MarkReady() {
		t.Fatal("could not start owner gate", err)
	}
	entered, stopped, release, complete := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	handler := gate.AuthorityCommand(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		close(entered)
		<-request.Context().Done()
		close(stopped)
		<-release
	}))
	go func() {
		defer close(complete)
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/owned", nil))
	}()
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-entered:
	case <-timer.C:
		t.Fatal("authority did not admit the command")
	}
	cancel()
	drained := phase.BeginDrain()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("authority closure did not cancel the admitted HTTP context")
	}
	select {
	case <-drained:
		t.Error("authority released the command before its handler stopped")
	default:
	}
	close(release)
	select {
	case <-complete:
	case <-time.After(time.Second):
		t.Fatal("handler did not complete")
	}
	<-drained
}
