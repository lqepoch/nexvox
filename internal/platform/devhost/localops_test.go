//go:build linux || darwin

package devhost

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/lqepoch/nexvox/internal/observability"
	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
	"github.com/lqepoch/nexvox/internal/platform/localops"
	"github.com/lqepoch/nexvox/internal/platform/transporthost"
)

func TestLocalCommandAdmissionClosesBeforeDrainCompletes(t *testing.T) {
	var phase lifecycle.Lifecycle
	started, release, ended := make(chan struct{}), make(chan struct{}), make(chan struct{})
	handler := testLocalAdmission(t, t.Context(), &phase).Command(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(started)
		<-release
	}))
	req := httptest.NewRequest(http.MethodPost, restPath, nil)
	starting := httptest.NewRecorder()
	handler.ServeHTTP(starting, req)
	if starting.Code != http.StatusServiceUnavailable {
		t.Fatal("starting command admitted a request before readiness")
	}
	phase.MarkReady()
	go func() {
		defer close(ended)
		handler.ServeHTTP(httptest.NewRecorder(), req)
	}()
	<-started
	drained := phase.BeginDrain()
	rejected := httptest.NewRecorder()
	handler.ServeHTTP(rejected, req)
	if rejected.Code != http.StatusServiceUnavailable || phase.State() != lifecycle.Draining {
		t.Fatal("draining command still admitted a new request")
	}
	socket := httptest.NewRecorder()
	testLocalAdmission(t, t.Context(), &phase).Upgrade(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("draining command delegated a socket upgrade")
	})).ServeHTTP(socket, httptest.NewRequest(http.MethodGet, socketPath, nil))
	if socket.Code != http.StatusServiceUnavailable {
		t.Fatal("draining command did not reject a fresh websocket")
	}
	close(release)
	<-ended
	<-drained
	if phase.State() != lifecycle.Ended {
		t.Fatal("finished admitted request did not resolve drain")
	}
}

func TestLocalOwnerCancellationFencesReadyEdges(t *testing.T) {
	var phase lifecycle.Lifecycle
	phase.MarkReady()
	owner, cancel := context.WithCancel(t.Context())
	cancel()
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("canceled owner delegated a request")
	})
	for _, tc := range []struct {
		name    string
		path    string
		method  string
		handler http.Handler
	}{
		{"command", restPath, http.MethodPost, testLocalAdmission(t, owner, &phase).Command(next)},
		{"socket", socketPath, http.MethodGet, testLocalAdmission(t, owner, &phase).Upgrade(next)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			tc.handler.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
			if w.Code != http.StatusServiceUnavailable || w.Header().Get("Cache-Control") != "private, no-store" {
				t.Fatalf("canceled owner response = %d", w.Code)
			}
		})
	}
	select {
	case <-phase.BeginDrain():
	default:
		t.Fatal("a rejected command retained an admission lease")
	}
}

type probeReply struct {
	status int
	body   string
	header http.Header
}

func getOps(t *testing.T, client *http.Client, origin, method, path string, modify func(*http.Request)) probeReply {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), method, origin+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if modify != nil {
		modify(request)
	}
	result, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer result.Body.Close()
	data, err := io.ReadAll(io.LimitReader(result.Body, 16*1024+1))
	if err != nil || len(data) > 16*1024 {
		t.Fatal("local ops response exceeded its read budget")
	}
	return probeReply{result.StatusCode, string(data), result.Header}
}

func TestActualLocalCLIProbeMountAndWitnessedPublication(t *testing.T) {
	file, token := writeFixture(t, true, true)
	binary := filepath.Join(t.TempDir(), "nexvox-local")
	buildCtx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	build := exec.CommandContext(buildCtx, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-o", binary, "../../../cmd/nexvox-local")
	log, err := build.CombinedOutput()
	cancel()
	if err != nil {
		t.Fatalf("build actual nexvox-local with probes: %v\n%s", err, log)
	}
	start := &stdoutCapture{ready: make(chan string, 1)}
	var stderr bytes.Buffer
	host := exec.CommandContext(t.Context(), binary, "--fixture", file, "--bind", "127.0.0.1:0")
	host.Stdout, host.Stderr = start, &stderr
	if err := host.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- host.Wait(); close(done) }()
	t.Cleanup(func() { _ = host.Process.Kill(); <-done })
	var origin string
	select {
	case origin = <-start.ready:
	case err := <-done:
		t.Fatalf("local ops host failed before startup: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("local ops host did not start")
	}
	literal, ok := strings.CutPrefix(origin, "http://")
	endpoint, err := netip.ParseAddrPort(literal)
	if !ok || err != nil || endpoint.Addr() != netip.MustParseAddr("127.0.0.1") || endpoint.Port() == 0 {
		t.Fatal("local ops host returned a nonliteral endpoint")
	}

	transport := &http.Transport{}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport, Timeout: 2 * time.Second}
	for _, tc := range []struct{ path, body string }{{localops.LivePath, "alive\n"}, {localops.ReadyPath, "ready\n"}} {
		get := getOps(t, client, origin, http.MethodGet, tc.path, nil)
		head := getOps(t, client, origin, http.MethodHead, tc.path, nil)
		if get.status != 200 || get.body != tc.body || head.status != 200 || head.body != "" ||
			get.header.Get("Cache-Control") != "private, no-store" || head.header.Get("Content-Length") != get.header.Get("Content-Length") {
			t.Fatalf("actual GET/HEAD %s = %+v %+v", tc.path, get, head)
		}
	}
	for _, mutate := range []func(*http.Request){
		func(r *http.Request) { r.Host = "not-real-loopback.invalid" },
		func(r *http.Request) { r.Header.Set("X-Forwarded-For", "192.0.2.16") },
		func(r *http.Request) { r.Header.Set("X-Real-IP", "127.0.0.1") },
	} {
		got := getOps(t, client, origin, http.MethodGet, localops.MetricsPath, mutate)
		if got.status != 403 || strings.Contains(got.body, "nexvox_") || got.header.Get("Cache-Control") != "private, no-store" {
			t.Fatal("a forwarded or mismatched host obtained actual CLI metrics")
		}
	}

	const publishedZero = "nexvox_message_milestones_total{milestone=\"published\"} 0\n"
	const publishedOne = "nexvox_message_milestones_total{milestone=\"published\"} 1\n"
	initial := getOps(t, client, origin, http.MethodGet, localops.MetricsPath, nil)
	if initial.status != 200 || initial.header.Get("Content-Type") != observability.ContentType || !strings.Contains(initial.body, publishedZero) {
		t.Fatal("startup scrape incorrectly suggested a publication or readiness-dependent metrics")
	}

	dialer := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	ws, _, err := dialer.DialContext(t.Context(), "ws://"+literal+socketPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	testWS(t, ws, 1, "connect", map[string]string{"token": token}, true)
	testWS(t, ws, 2, "subscribe", map[string]string{"channel": topic}, true)
	firstCode, first := testPost(t, client, origin, restPath, token, "ops-key", sampleMessage, false, false)
	replayCode, replay := testPost(t, client, origin, restPath, token, "ops-key", sampleMessage, false, false)
	if firstCode != 202 || replayCode != 202 || first.ID == "" || replay.ID != first.ID {
		t.Fatal("actual REST did not accept and replay one message")
	}
	if err := ws.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var event testFrame
	if err := ws.ReadJSON(&event); err != nil || event.Push == nil || event.Push.Pub == nil ||
		event.Push.Channel != topic || event.Push.Pub.Data.ID != first.ID || event.Push.Pub.Data.Body != sampleMessage {
		t.Fatalf("actual WebSocket did not receive matching publication: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	var final probeReply
	for time.Now().Before(deadline) {
		final = getOps(t, client, origin, http.MethodGet, localops.MetricsPath, nil)
		if strings.Contains(final.body, publishedOne) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if final.status != 200 || !strings.Contains(final.body, publishedOne) {
		t.Fatal("actual settled dispatch not reflected in local CLI metrics")
	}
	for _, stage := range []string{"persisted", "delivered", "read"} {
		if !strings.Contains(final.body, "nexvox_message_milestones_total{milestone=\""+stage+"\"} 0\n") {
			t.Fatalf("broker publication was incorrectly promoted to %s", stage)
		}
	}
	for _, forbidden := range []string{first.ID, token, sampleMessage, "test-tenant", "test-actor"} {
		if strings.Contains(final.body, forbidden) {
			t.Fatal("local CLI metrics exposed private data")
		}
	}

	if err := host.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := ws.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, _, err = ws.ReadMessage()
	var idle net.Error
	if err == nil || errors.As(err, &idle) && idle.Timeout() {
		t.Fatalf("mounted ops interrupted bounded CLI shutdown: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("host drain did not finish")
	}
	if start.String() != origin+"\n" || strings.Contains(stderr.String(), token) {
		t.Fatal("host emitted logs containing fixture credentials")
	}
}

func testLocalAdmission(t *testing.T, owner context.Context, phase *lifecycle.Lifecycle) *transporthost.IngressAdmission {
	t.Helper()
	gate, err := transporthost.NewIngressAdmission(owner, phase, unavailable)
	if err != nil {
		t.Fatal(err)
	}
	return gate
}
