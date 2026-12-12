//go:build linux || darwin

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	sdk "github.com/centrifugal/centrifuge-go"
	"github.com/lqepoch/nexvox/internal/platform/localops"
)

const diagnosticOverflow = "nexvox_diagnostic_discards_total{reason=\"overflow\"}"
const diagnosticFailed = "nexvox_diagnostic_sink_failures_total"
const diagnosticFiltered = "nexvox_diagnostic_filtered_total"

type heldFirstDiagnostic struct {
	began, release chan struct{}
	once           sync.Once
}

func (s *heldFirstDiagnostic) Write(line []byte) (int, error) {
	var first bool
	s.once.Do(func() { first = true })
	if first {
		close(s.began)
		<-s.release
		return len(line) / 2, io.ErrShortWrite
	}
	return len(line), nil
}

func startPumpMetricsHost(t *testing.T, level string, sink io.Writer) (*http.Client, string, string, func()) {
	t.Helper()
	file, token := writeFixture(t, true, true)
	ctx, cancel := context.WithCancel(t.Context())
	stdout := &stdoutCapture{ready: make(chan string, 1)}
	done := make(chan error, 1)
	go func() {
		done <- runCommand(ctx, []string{"--fixture", file}, stdout, sink, func(string) (string, bool) { return level, true })
		close(done)
	}()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("local host stop: %v", err)
			}
		case <-time.After(drainBudget + time.Second):
			t.Error("local host did not stop")
		}
	})
	t.Cleanup(stop)
	var origin string
	select {
	case origin = <-stdout.ready:
	case err := <-done:
		t.Fatalf("startup: %v", err)
	case <-time.After(budgetForPumpMetrics):
		t.Fatal("startup timeout")
	}
	literal, ok := strings.CutPrefix(origin, "http://")
	address, err := netip.ParseAddrPort(literal)
	if !ok || err != nil || address.Addr() != netip.MustParseAddr("127.0.0.1") || address.Port() == 0 {
		t.Fatal("host did not announce owned IPv4 loopback")
	}
	transport := &http.Transport{}
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{Transport: transport, Timeout: time.Second}, origin, token, stop
}

const budgetForPumpMetrics = 4 * time.Second

func metricLine(body, name string, value int) bool {
	return strings.Contains("\n"+body, fmt.Sprintf("\n%s %d\n", name, value))
}

func TestLoopbackMetricsSeparateOffFilteringFromLoss(t *testing.T) {
	client, origin, _, _ := startPumpMetricsHost(t, "Off", io.Discard)
	before := getOps(t, client, origin, http.MethodGet, localops.MetricsPath, nil)
	if code, _ := testPost(t, client, origin, restPath, "", "filtered", sampleMessage, false, false); code != 401 {
		t.Fatalf("admission status %d", code)
	}
	after := getOps(t, client, origin, http.MethodGet, localops.MetricsPath, nil)
	// Both startup and the 401 must be filtered; startup can race the first scrape.
	// 启动及 401 事件必须被过滤；启动事件可能与首次抓取并发。
	deadline := time.Now().Add(time.Second)
	for !metricLine(after.body, diagnosticFiltered, 2) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
		after = getOps(t, client, origin, http.MethodGet, localops.MetricsPath, nil)
	}
	if before.status != 200 || after.status != 200 || !metricLine(after.body, diagnosticFiltered, 2) ||
		!metricLine(after.body, diagnosticOverflow, 0) || !metricLine(after.body, diagnosticFailed, 0) {
		t.Fatal("Off did not separate intentional filtering from loss")
	}
}

func TestLoopbackPumpMetricsAndSDKProgressWhileDiagnosticWriterBlocked(t *testing.T) {
	sink := &heldFirstDiagnostic{began: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(sink.release) })
	defer release()
	client, origin, token, stop := startPumpMetricsHost(t, "Full", sink)
	select {
	case <-sink.began:
	case <-time.After(budgetForPumpMetrics):
		t.Fatal("startup did not reach held writer")
	}
	check := func(overflow, failures int) {
		t.Helper()
		get := getOps(t, client, origin, http.MethodGet, localops.MetricsPath, nil)
		head := getOps(t, client, origin, http.MethodHead, localops.MetricsPath, nil)
		if get.status != 200 || head.status != 200 || head.body != "" || get.header.Get("Content-Length") != head.header.Get("Content-Length") ||
			get.header.Get("Cache-Control") != "private, no-store" || get.header.Get("X-Content-Type-Options") != "nosniff" ||
			!metricLine(get.body, diagnosticFiltered, 0) || !metricLine(get.body, diagnosticOverflow, overflow) || !metricLine(get.body, diagnosticFailed, failures) ||
			strings.Contains(get.body, token) || strings.Contains(get.body, sampleMessage) ||
			!metricLine(get.body, `nexvox_diagnostic_discards_total{reason="closed"}`, 0) ||
			!metricLine(get.body, `nexvox_diagnostic_discards_total{reason="invalid"}`, 0) ||
			!metricLine(get.body, `nexvox_diagnostic_discards_total{reason="shutdown"}`, 0) {
			t.Fatal("unexpected bounded private metric response")
		}
	}
	check(0, 0)
	for i := 0; i < localDiagnosticCapacity+2; i++ {
		if code, _ := testPost(t, client, origin, restPath, "", "held-queue", sampleMessage, false, false); code != 401 {
			t.Fatalf("admission status %d", code)
		}
		if i+1 == localDiagnosticCapacity {
			check(0, 0)
		}
	}
	check(2, 0)
	ctx, cancel := context.WithTimeout(t.Context(), budgetForPumpMetrics)
	defer cancel()
	address := strings.TrimPrefix(origin, "http://")
	consumer := sdk.NewJsonClient("ws://"+address+socketPath, sdk.Config{
		Token: token, HandshakeTimeout: time.Second, MinReconnectDelay: time.Minute, MaxReconnectDelay: time.Minute,
		Proxy: func(*http.Request) (*url.URL, error) { return nil, nil },
		NetDialContext: func(ctx context.Context, network, target string) (net.Conn, error) {
			if target != address {
				return nil, errors.New("only the owned listener is allowed")
			}
			return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, network, target)
		},
	})
	defer consumer.Close()
	sub, err := consumer.NewSubscription(topic)
	if err != nil {
		t.Fatal(err)
	}
	type publication struct {
		ID   string `json:"message_id"`
		Body string `json:"body"`
	}
	ready := make(chan struct{})
	var subscribed sync.Once
	payloads := make(chan publication, 8)
	sub.OnSubscribed(func(sdk.SubscribedEvent) { subscribed.Do(func() { close(ready) }) })
	sub.OnPublication(func(e sdk.PublicationEvent) {
		var record publication
		if json.Unmarshal(e.Data, &record) != nil {
			return
		}
		select {
		case payloads <- record:
		default:
		}
	})
	if err := sub.Subscribe(); err != nil {
		t.Fatal(err)
	}
	if err := consumer.Connect(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("SDK subscription not acknowledged")
	}
	const probe = "unmeasured warmup"
	witnessed := false
	for i := 0; i < 5 && !witnessed; i++ {
		code, _ := testPost(t, client, origin, restPath, token, fmt.Sprintf("warm-%d", i), probe, false, false)
		if code != 202 {
			t.Fatalf("warmup status %d", code)
		}
		select {
		case event := <-payloads:
			witnessed = event.Body == probe
		case <-time.After(120 * time.Millisecond):
		case <-ctx.Done():
			t.Fatal("SDK warmup timed out")
		}
	}
	if !witnessed {
		t.Fatal("SDK live readiness not witnessed")
	}
	code, receipt := testPost(t, client, origin, restPath, token, "sdk-while-held", sampleMessage, false, false)
	if code != 202 || receipt.ID == "" {
		t.Fatal("REST acceptance blocked by diagnostics")
	}
	for {
		select {
		case event := <-payloads:
			if event.Body == probe {
				continue
			}
			if event.ID != receipt.ID || event.Body != sampleMessage {
				t.Fatal("SDK received wrong publication")
			}
		case <-ctx.Done():
			t.Fatal("SDK publication blocked by diagnostics")
		}
		break
	}
	held := getOps(t, client, origin, http.MethodGet, localops.MetricsPath, nil)
	if held.status != 200 || !metricLine(held.body, diagnosticFailed, 0) ||
		getOps(t, client, origin, http.MethodGet, localops.ReadyPath, nil).status != 200 {
		t.Fatal("held write was treated as a completed failure")
	}
	release()
	deadline := time.Now().Add(time.Second)
	for {
		observed := getOps(t, client, origin, http.MethodGet, localops.MetricsPath, nil)
		if observed.status == 200 && metricLine(observed.body, diagnosticFailed, 1) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("short write did not increment the distinct failure series")
		}
		time.Sleep(10 * time.Millisecond)
	}
	stop()
}
