package localops

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/observability"
	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
)

type addressOnly struct{ address net.Addr }

func (a addressOnly) Accept() (net.Conn, error) { return nil, net.ErrClosed }
func (a addressOnly) Close() error              { return nil }
func (a addressOnly) Addr() net.Addr            { return a.address }

func localServer(t *testing.T, state *lifecycle.Lifecycle, counters *observability.Recorder) (*httptest.Server, http.Handler) {
	t.Helper()
	server := httptest.NewUnstartedServer(nil)
	probes, err := New(server.Listener, state, counters)
	if err != nil {
		server.Close()
		t.Fatal(err)
	}
	server.Config.Handler = probes
	server.Config.ReadHeaderTimeout = time.Second
	server.Config.WriteTimeout = time.Second
	server.Start()
	t.Cleanup(server.Close)
	return server, probes
}

type result struct {
	code int
	head http.Header
	body string
}

func call(t *testing.T, server *httptest.Server, method, path string, change func(*http.Request)) result {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, server.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if change != nil {
		change(req)
	}
	response, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, maxMetricsBytes+1))
	if err != nil {
		t.Fatal(err)
	}
	if response.Header.Get("Cache-Control") != "private, no-store" ||
		response.Header.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatal("missing conservative response headers")
	}
	return result{response.StatusCode, response.Header, string(data)}
}

func TestRealReadinessDuringDrain(t *testing.T) {
	var state lifecycle.Lifecycle
	var counters observability.Recorder
	s, _ := localServer(t, &state, &counters)
	check := func(path string, wantCode int, body string) {
		t.Helper()
		get := call(t, s, http.MethodGet, path, nil)
		head := call(t, s, http.MethodHead, path, nil)
		if get.code != wantCode || get.body != body || head.code != wantCode || head.body != "" ||
			get.head.Get("Content-Length") != strconv.Itoa(len(body)) || head.head.Get("Content-Length") != get.head.Get("Content-Length") {
			t.Fatalf("GET or HEAD %s result = %+v %+v", path, get, head)
		}
	}
	check(LivePath, http.StatusOK, "alive\n")
	check(ReadyPath, http.StatusServiceUnavailable, "not ready\n")
	if !state.MarkReady() {
		t.Fatal("could not start real lifecycle")
	}
	check(ReadyPath, http.StatusOK, "ready\n")
	complete, ok := state.Admit()
	if !ok {
		t.Fatal("real lifecycle did not admit test work")
	}
	defer complete()
	draining := state.BeginDrain()
	select {
	case <-draining:
		t.Fatal("positive active work did not keep lifecycle in drain")
	default:
	}
	check(LivePath, http.StatusOK, "alive\n")
	check(ReadyPath, http.StatusServiceUnavailable, "not ready\n")
	metric := call(t, s, http.MethodGet, MetricsPath, nil)
	if metric.code != 200 || !strings.Contains(metric.body, "nexvox_admission_requests_total") {
		t.Fatal("real draining node lost its local metrics snapshot")
	}
	complete()
	<-draining
	if state.MarkReady() {
		t.Fatal("ended lifecycle reopened")
	}
	check(LivePath, http.StatusServiceUnavailable, "not live\n")
	check(ReadyPath, http.StatusServiceUnavailable, "not ready\n")
}

func TestMetricsOverActualTCPUseOnlyFixedSchema(t *testing.T) {
	var state lifecycle.Lifecycle
	var counters observability.Recorder
	s, _ := localServer(t, &state, &counters)
	counters.Record(observability.AdmissionDenied)
	counters.Record(observability.MessageAccepted)
	counters.ObserveAcceptanceLatency(5 * time.Millisecond)

	const notMetric = "synthetic-private-unstructured-label"
	get := call(t, s, http.MethodGet, MetricsPath, func(r *http.Request) {
		r.Header.Set("Authorization", "Bearer "+notMetric)
		r.Header.Set("X-Actor", notMetric)
	})
	head := call(t, s, http.MethodHead, MetricsPath, nil)
	if get.code != 200 || get.head.Get("Content-Type") != observability.ContentType ||
		len(get.body) > maxMetricsBytes || !strings.HasSuffix(get.body, "\n") ||
		strings.Contains(get.body, notMetric) || strings.Contains(get.body, "nexvox_diagnostic_") || head.code != 200 || head.body != "" ||
		head.head.Get("Content-Length") != strconv.Itoa(len(get.body)) {
		t.Fatalf("unbounded or untyped metrics response: status=%d bytes=%d", get.code, len(get.body))
	}
	for _, line := range []string{
		"nexvox_admission_requests_total{outcome=\"denied\"} 1\n",
		"nexvox_message_milestones_total{milestone=\"accepted\"} 1\n",
		"nexvox_message_milestones_total{milestone=\"persisted\"} 0\n",
		"nexvox_message_acceptance_duration_seconds_bucket{le=\"0.005\"} 1\n",
	} {
		if !strings.Contains(get.body, line) {
			t.Fatalf("missing real counter: %s", line)
		}
	}

	// Scrapes can race counter updates without mutating readiness or corrupting exposition.
	// 抓取可以与计数更新并行，但不得改变就绪状态或损坏指标格式。
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			counters.Record(observability.MessagePublished)
		}
	})
	for range 5 {
		r := call(t, s, http.MethodGet, MetricsPath, nil)
		if r.code != 200 || !strings.Contains(r.body, "# TYPE nexvox_message_milestones_total counter\n") {
			t.Fatal("coherent snapshot missing under concurrent update")
		}
	}
	wg.Wait()
	got := call(t, s, http.MethodGet, MetricsPath, nil)
	if !strings.Contains(got.body, "nexvox_message_milestones_total{milestone=\"published\"} 100\n") ||
		call(t, s, http.MethodGet, ReadyPath, nil).code != 503 {
		t.Fatal("metrics exposure altered real readiness or lost events")
	}
}

func TestExactRoutesAndProxyDefensesOverTCP(t *testing.T) {
	var state lifecycle.Lifecycle
	var counters observability.Recorder
	s, _ := localServer(t, &state, &counters)
	for _, tc := range []struct {
		name, method, path string
		edit               func(*http.Request)
		want               int
	}{
		{"unknown", "GET", "/health", nil, 404},
		{"trailing slash", "GET", "/livez/", nil, 404},
		{"alternate percent path", "GET", "/%6civez", nil, 404},
		{"query", "GET", "/livez?label=hidden", nil, 404},
		{"empty query", "GET", "/readyz?", nil, 404},
		{"post", "POST", "/livez", nil, 405},
		{"options", "OPTIONS", "/metrics", nil, 405},
		{"with body", "GET", "/livez", func(r *http.Request) { r.Body = io.NopCloser(strings.NewReader("data")); r.ContentLength = 4 }, 400},
		{"wrong literal host", "GET", "/metrics", func(r *http.Request) { r.Host = "not-the-socket.invalid" }, 403},
		{"forwarded", "GET", "/metrics", func(r *http.Request) { r.Header.Set("Forwarded", "for=127.0.0.1") }, 403},
		{"x-forwarded", "GET", "/metrics", func(r *http.Request) { r.Header.Set("X-Forwarded-Host", "127.0.0.1") }, 403},
		{"real-ip", "HEAD", "/metrics", func(r *http.Request) { r.Header.Set("X-Real-IP", "127.0.0.1") }, 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := call(t, s, tc.method, tc.path, tc.edit)
			if got.code != tc.want || strings.Contains(got.body, "nexvox_") ||
				(tc.method == "HEAD" && got.body != "") || (tc.want == 405 && got.head.Get("Allow") != "GET, HEAD") {
				t.Fatalf("unsafe or inaccurate response: %+v", got)
			}
		})
	}
}

func TestWrongSocketAndNonloopbackFailClosed(t *testing.T) {
	var state lifecycle.Lifecycle
	var counters observability.Recorder
	s, probes := localServer(t, &state, &counters)
	address := s.Listener.Addr().(*net.TCPAddr)
	bound, ok := literalTCP(address)
	if !ok {
		t.Fatal("fixture listener is not literal loopback")
	}
	localPeer := netip.AddrPortFrom(bound.Addr(), 1111).String()
	alias := "127.0.0.2:1111"
	if bound.Addr().Is6() {
		alias = "[::ffff:127.0.0.1]:1111"
	}
	for _, tc := range []struct {
		name         string
		remote       string
		localAddress *net.TCPAddr
		url          string
		want         int
	}{
		{"nonloopback IPv4", "192.0.2.1:1111", address, MetricsPath, 403},
		{"nonloopback IPv6", "[2001:db8::1]:1111", address, MetricsPath, 403},
		{"missing socket", localPeer, nil, MetricsPath, 403},
		{"wrong local socket port", localPeer, &net.TCPAddr{IP: address.IP, Port: address.Port%65535 + 1}, MetricsPath, 403},
		{"wrong local socket IP", localPeer, &net.TCPAddr{IP: net.IPv4zero, Port: address.Port}, MetricsPath, 403},
		{"spoofed loopback peer alias", alias, address, MetricsPath, 403},
		{"absolute-form proxy target", localPeer, address, "http://" + address.String() + MetricsPath, 404},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.url, nil)
			req.RemoteAddr = tc.remote
			req.Host = address.String()
			req.Header.Set("Authorization", "Bearer never-in-output")
			if tc.localAddress != nil {
				req = req.WithContext(context.WithValue(req.Context(), http.LocalAddrContextKey, tc.localAddress))
			}
			w := httptest.NewRecorder()
			probes.ServeHTTP(w, req)
			if w.Code != tc.want || strings.Contains(w.Body.String(), "never-in-output") ||
				strings.Contains(w.Body.String(), "nexvox_") {
				t.Fatalf("caller outside exact local socket received metrics: %d %s", w.Code, w.Body.String())
			}
		})
	}
}

func TestCannotMountOnWildcardOrUnauthoritativeListener(t *testing.T) {
	var state lifecycle.Lifecycle
	var counters observability.Recorder
	for _, addr := range []net.Addr{
		&net.TCPAddr{IP: net.IPv4zero, Port: 9090},
		&net.TCPAddr{IP: net.IPv6zero, Port: 9090},
		&net.TCPAddr{IP: net.IPv4(192, 0, 2, 5), Port: 9090},
		&net.TCPAddr{IP: net.IPv4(127, 0, 0, 2), Port: 9090},
		&net.TCPAddr{IP: net.IPv6loopback, Port: 9090, Zone: "lo"},
		&net.TCPAddr{IP: net.IPv6loopback, Port: 0},
		&net.TCPAddr{IP: net.IPv6loopback, Port: 65536},
		&net.UnixAddr{Name: "untrusted-socket", Net: "unix"},
	} {
		if handler, err := New(addressOnly{addr}, &state, &counters); handler != nil || !errors.Is(err, ErrConfig) {
			t.Fatalf("unsafe listener %v was accepted", addr)
		}
	}
	literal := addressOnly{&net.TCPAddr{IP: net.IPv6loopback, Port: 9090}}
	if _, err := New(literal, &state, &counters); err != nil {
		t.Fatal("literal IPv6 listener contract was rejected")
	}
	if handler, err := New(literal, nil, &counters); handler != nil || !errors.Is(err, ErrConfig) {
		t.Fatal("unconfigured lifecycle did not fail closed")
	}
	if handler, err := New(literal, &state, nil); handler != nil || !errors.Is(err, ErrConfig) {
		t.Fatal("unconfigured metrics recorder did not fail closed")
	}
	var bounded metricsBuffer
	if n, err := bounded.Write(make([]byte, maxMetricsBytes)); n != maxMetricsBytes || err != nil {
		t.Fatal("metrics byte ceiling rejected its boundary")
	}
	if n, err := bounded.Write([]byte{0}); n != 0 || err == nil || bounded.content.Len() != maxMetricsBytes {
		t.Fatal("metrics byte ceiling allowed an over-cap export")
	}
}
