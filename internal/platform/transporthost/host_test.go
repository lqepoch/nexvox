package transporthost

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type observedListener struct {
	net.Listener
	once   sync.Once
	closed chan struct{}
}

func (l *observedListener) Close() error {
	err := l.Listener.Close()
	l.once.Do(func() { close(l.closed) })
	return err
}

func listen(t *testing.T) *observedListener {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return &observedListener{Listener: l, closed: make(chan struct{})}
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case x := <-ch:
		return x
	case <-time.After(3 * time.Second):
		t.Fatal("owned transport did not reach expected state")
		var zero T
		return zero
	}
}

func TestHTTPAndRealUpgradeDrainTogether(t *testing.T) {
	listener := listen(t)
	requestStarted, releaseRequest := make(chan struct{}), make(chan struct{})
	releaseApp := make(chan struct{})
	upgraded := make(chan *websocket.Conn, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /run", func(w http.ResponseWriter, r *http.Request) {
		close(requestStarted)
		select {
		case <-releaseRequest:
			_, _ = io.WriteString(w, "done")
		case <-r.Context().Done():
		}
	})
	mux.HandleFunc("GET /socket", func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		socket, err := upgrader.Upgrade(w, r, nil)
		if err == nil {
			upgraded <- socket
		}
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: time.Second}
	appDeadline := make(chan time.Time, 1)
	host, err := Start(server, listener, func(ctx context.Context) error {
		d, _ := ctx.Deadline()
		appDeadline <- d
		select {
		case <-releaseApp:
			return (<-upgraded).Close()
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	owner, cancelOwner := context.WithCancel(t.Context())
	defer cancelOwner()
	socket, _, err := (&websocket.Dialer{HandshakeTimeout: time.Second}).DialContext(t.Context(), "ws://"+listener.Addr().String()+"/socket", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = socket.Close() })
	client := &http.Client{Transport: &http.Transport{}, Timeout: 3 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	requestDone := make(chan string, 1)
	go func() {
		resp, err := client.Get("http://" + listener.Addr().String() + "/run")
		if err != nil {
			requestDone <- ""
			return
		}
		defer resp.Body.Close()
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 16))
		requestDone <- string(data)
	}()
	receive(t, requestStarted)
	cancelOwner()
	drain, cancel := context.WithTimeout(context.WithoutCancel(owner), 2*time.Second)
	defer cancel()
	wantDeadline, _ := drain.Deadline()
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- host.Shutdown(drain) }()

	// Both closers reach their barrier before either operation is released.
	// 两个关闭过程都必须到达各自的屏障，才能释放任一操作。
	receive(t, listener.closed)
	receive(t, host.Done())
	if got := receive(t, appDeadline); !got.Equal(wantDeadline) {
		t.Fatal("app did not inherit the caller's drain deadline")
	}
	select {
	case err := <-shutdownDone:
		t.Fatalf("shutdown completed with admitted HTTP and app work still held: %v", err)
	default:
	}
	close(releaseApp)
	if err := socket.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := socket.ReadMessage(); err == nil {
		t.Fatal("upgraded socket remained open")
	} else if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
		t.Fatal("upgraded socket merely timed out")
	}
	close(releaseRequest)
	if got := receive(t, requestDone); got != "done" {
		t.Fatal("HTTP shutdown did not let the admitted handler finish")
	}
	if err := receive(t, shutdownDone); err != nil {
		t.Fatal(err)
	}
}

func TestObservedServeFailurePreservedAcrossShutdown(t *testing.T) {
	listener := listen(t)
	appFailure := errors.New("synthetic upgraded app close failure")
	host, err := Start(&http.Server{ReadHeaderTimeout: time.Second}, listener, func(context.Context) error { return appFailure })
	if err != nil {
		t.Fatal(err)
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	receive(t, host.Done())
	receive(t, host.Done())
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err = host.Shutdown(ctx)
	if !errors.Is(err, net.ErrClosed) || !errors.Is(err, appFailure) {
		t.Fatalf("shutdown lost an already observed serve or app failure: %v", err)
	}
}

func TestHTTPDrainDeadlineForcesHeldConnectionClosed(t *testing.T) {
	listener := listen(t)
	requestStarted, requestCanceled := make(chan struct{}), make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(requestStarted)
		<-r.Context().Done()
		close(requestCanceled)
	})
	host, err := Start(&http.Server{Handler: handler, ReadHeaderTimeout: time.Second}, listener, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{}, Timeout: 3 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	clientDone := make(chan error, 1)
	go func() {
		resp, err := client.Get("http://" + listener.Addr().String())
		if resp != nil {
			_ = resp.Body.Close()
		}
		clientDone <- err
	}()
	receive(t, requestStarted)
	if err := host.Shutdown(context.Background()); !errors.Is(err, ErrShutdownContext) {
		t.Fatalf("unbounded shutdown context was accepted: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := host.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("held request did not exhaust the shutdown budget: %v", err)
	}
	receive(t, requestCanceled)
	if err := receive(t, clientDone); err == nil {
		t.Fatal("forced shutdown left the held HTTP request alive")
	}
}

func TestRejectsMissingRequiredApplicationCloser(t *testing.T) {
	if _, err := Start(&http.Server{}, listen(t), nil); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("missing application closer not rejected: %v", err)
	}
}
