//go:build linux || darwin

package devhost

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/centrifugal/centrifuge-go"
)

func TestActualNexVoxWorldDirectCalibration(t *testing.T) {
	profile := os.Getenv("NEXVOX_LOCAL_WORLD_CALIBRATION")
	switch profile {
	case "":
		t.Skip("opt-in formal local World Class A calibration")
	case "1", "wss-baseline":
	default:
		t.Fatal("unknown formal World calibration profile")
	}
	t.Setenv(logLevelEnv, "Low")
	const peers, events = worldCalibrationPeers, worldCalibrationEvents
	const phaseBudget = 16 * time.Second
	const period = 500 * time.Millisecond
	bin, file, token := prepareWorldCalibration(t)
	var origin string
	var stop func()
	var secure *worldCalibrationTLS
	if profile == "wss-baseline" {
		cert, key, roots := newLocalTLSFixture(t, net.IPv4(127, 0, 0, 1))
		endpoint, pid, stopTLS := startFormalLocalTLSOwned(t, bin, file, cert, key)
		origin, stop = "https://"+endpoint.String(), stopTLS
		secure = &worldCalibrationTLS{endpoint: endpoint, config: &tls.Config{
			RootCAs: roots, MinVersion: tls.VersionTLS13, NextProtos: []string{"http/1.1"},
		}}
		if newWorldWSSWitness != nil {
			secure.witness = newWorldWSSWitness(t, pid, endpoint, peers)
		} else {
			t.Log("world_wss_resource_evidence=incomplete platform_without_owned_proc")
		}
	} else {
		origin, stop = liveLocalCommand(t, bin, file)
	}
	defer stop()
	if secure != nil {
		secure.client = &http.Client{
			Transport:     &http.Transport{TLSClientConfig: secure.config, DialContext: secure.dial},
			Timeout:       2 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
		defer secure.client.CloseIdleConnections()
	} else {
		defer http.DefaultClient.CloseIdleConnections()
	}
	ctx, cancel := context.WithTimeout(t.Context(), phaseBudget)
	defer cancel()
	inboxes := make([]<-chan worldCalibrationFrame, peers)
	var failures atomic.Int64
	setupStart := time.Now()
	for i := range inboxes {
		var closePeer func()
		inboxes[i], closePeer = startWorldCalibrationPeerWithTLS(t, ctx, origin, token, i, &failures, nil, secure)
		defer closePeer()
	}
	setup := time.Since(setupStart)

	type offered struct {
		ordinal int
		body    string
		start   time.Time
		ack     time.Duration
	}
	publish := func(periodIndex int, body string, window worldWSSOfferWindow) (string, offered) {
		t.Helper()
		item := offered{ordinal: periodIndex, body: body, start: time.Now()}
		request, err := json.Marshal(struct {
			Body string `json:"body"`
		}{body})
		if err != nil || ctx.Err() != nil {
			t.Fatal("calibration publication not started")
		}
		if !window.scheduled.IsZero() {
			item.start = time.Now()
			if !window.allows(item.start) {
				t.Fatalf("WSS offer %d outside its bounded slot (not sent or retried)", periodIndex)
			}
		}
		if secure != nil {
			id := secure.publish(t, ctx, token, request)
			item.ack = time.Since(item.start)
			return id, item
		}
		status, receipt, _ := tradePost(t, origin, worldDirectPath, token, string(request), false)
		item.ack = time.Since(item.start)
		if status != http.StatusOK || receipt.Status != "published" || receipt.ID == "" {
			t.Fatalf("Class A publication %d unconfirmed: HTTP %d (not retried)", periodIndex, status)
		}
		return receipt.ID, item
	}
	const warmup, terminal = worldCalibrationWarmup, worldCalibrationTerminal
	warmupID, warm := publish(-1, warmup, worldWSSOfferWindow{})
	for _, inbox := range inboxes {
		got := awaitSDKResult(t, ctx, inbox, "all-peer warmup")
		if got.id != warmupID || got.body != warmup {
			t.Fatal("unexpected warmup frame")
		}
	}
	warmupElapsed := time.Since(warm.start)
	if secure != nil && secure.witness != nil {
		secure.witness.checkpoint(t, "warmup")
	}

	timed := make(map[string]offered, events)
	acks := make([]time.Duration, 0, events)
	epoch := time.Now()
	if secure != nil {
		epoch = epoch.Add(worldWSSOfferLateness)
	}
	for i := range events {
		scheduled := epoch.Add(time.Duration(i) * period)
		var window worldWSSOfferWindow
		if secure != nil {
			window = worldWSSOfferWindow{scheduled: scheduled}
			// A previous ACK must not turn a missed slot into an immediate send.
			// 上一个确认不能将错过的时隙变成一次立即发送。
			if !window.canWait(time.Now()) {
				t.Fatalf("WSS offer %d missed its scheduled slot (not sent or retried)", i)
			}
		}
		timer := time.NewTimer(time.Until(scheduled))
		select {
		case <-ctx.Done():
			timer.Stop()
			t.Fatal("calibration elapsed before scheduled publication")
		case <-timer.C:
		}
		id, item := publish(i, worldCalibrationBody(i), window)
		if _, duplicate := timed[id]; duplicate || id == warmupID {
			t.Fatal("publication identifier reused")
		}
		timed[id] = item
		acks = append(acks, item.ack)
	}

	barrierID, _ := publish(events, terminal, worldWSSOfferWindow{})
	if _, duplicate := timed[barrierID]; duplicate || barrierID == warmupID {
		t.Fatal("terminal publication identifier reused")
	}
	latencies := make([]time.Duration, 0, peers*events)
	latest := epoch
	for i, inbox := range inboxes {
		var seen uint16
		for {
			got := awaitSDKResult(t, ctx, inbox, "numbered publication or terminal")
			if got.id == barrierID && got.body == terminal {
				if seen != (1<<events)-1 {
					t.Fatalf("peer %d missed a numbered publication before terminal", i)
				}
				break
			}
			item, known := timed[got.id]
			if !known || got.body != item.body || got.at.Before(item.start) {
				t.Fatalf("peer %d received an unexpected publication", i)
			}
			bit := uint16(1 << item.ordinal)
			if seen&bit != 0 {
				t.Fatalf("peer %d received a duplicate publication", i)
			}
			seen |= bit
			latencies = append(latencies, got.at.Sub(item.start))
			if got.at.After(latest) {
				latest = got.at
			}
		}
	}
	if secure != nil && secure.witness != nil {
		secure.witness.checkpoint(t, "terminal")
	}
	if len(latencies) != peers*events || failures.Load() != 0 {
		t.Fatalf("incomplete reconciliation or SDK errors: callbacks=%d errors=%d", len(latencies), failures.Load())
	}
	slices.Sort(acks)
	slices.Sort(latencies)
	if secure != nil {
		t.Logf("transport=wss tls=1.3 http_ack_samples=%d callback_samples=%d http_p99=%s publish_start_to_callback_p99=%s",
			len(acks), len(latencies), acks[(99*len(acks)+99)/100-1], latencies[(99*len(latencies)+99)/100-1])
	}
	t.Logf("local_only=true fixture_accounts=1 sockets=%d setup=%s warmup=1/%d warmup_elapsed=%s scheduled_publications_per_s=2 confirmed_http=%d timed_unique=%d timed_expected=%d terminal=1/%d missing=0 duplicate=0 unexpected=0 sdk_errors=0 through_terminal=true last_data_callback_since_start=%s http_p95=%s publish_start_to_callback_p95=%s",
		peers, setup, peers, warmupElapsed, len(acks), len(latencies), peers*events, peers, latest.Sub(epoch),
		acks[(95*len(acks)+99)/100-1], latencies[(95*len(latencies)+99)/100-1])
}

const (
	worldCalibrationPeers    = 32
	worldCalibrationEvents   = 8
	worldCalibrationWarmup   = "formal calibration warmup"
	worldCalibrationTerminal = "formal calibration terminal"
	worldWSSOfferLateness    = 50 * time.Millisecond
)

// worldWSSOfferWindow bounds scheduler jitter without catching up missed slots.
// worldWSSOfferWindow 限制调度抖动，不补发已错过的时隙。
type worldWSSOfferWindow struct {
	scheduled time.Time
}

func (w worldWSSOfferWindow) canWait(now time.Time) bool {
	return w.scheduled.IsZero() || now.Before(w.scheduled)
}

func (w worldWSSOfferWindow) allows(now time.Time) bool {
	return w.scheduled.IsZero() || !now.Before(w.scheduled) && now.Before(w.scheduled.Add(worldWSSOfferLateness))
}

func TestFormalWSSOfferWindowNeverCatchesUp(t *testing.T) {
	slot := time.Unix(1, 0)
	w := worldWSSOfferWindow{scheduled: slot}
	if !w.canWait(slot.Add(-time.Nanosecond)) || w.canWait(slot) || w.canWait(slot.Add(time.Nanosecond)) {
		t.Fatal("a previous ACK at or after this slot cannot produce a catch-up send")
	}
	if w.allows(slot.Add(-time.Nanosecond)) || !w.allows(slot) ||
		!w.allows(slot.Add(worldWSSOfferLateness-time.Nanosecond)) || w.allows(slot.Add(worldWSSOfferLateness)) {
		t.Fatal("actual WSS submission must be within the bounded slot")
	}
	if !(worldWSSOfferWindow{}).allows(slot) || !(worldWSSOfferWindow{}).canWait(slot) {
		t.Fatal("plain WS and barrier publications must not acquire a WSS schedule")
	}
}

type worldCalibrationFrame struct {
	id, body string
	at       time.Time
}

func worldCalibrationBody(i int) string { return fmt.Sprintf("formal calibration data %02d", i) }

func prepareWorldCalibration(t *testing.T) (string, string, string) {
	t.Helper()
	file, token := writeFixture(t, true, true)
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal("read owner-only fixture")
	}
	var fixture fixtureJSON
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal("decode owner-only fixture")
	}
	fixture.WorldBroadcast = &worldBroadcastFixtureJSON{Quota: worldCalibrationEvents + 2}
	raw, err = json.Marshal(fixture)
	if err != nil || os.WriteFile(file, raw, 0600) != nil {
		t.Fatal("write owner-only calibration fixture")
	}
	bin := filepath.Join(t.TempDir(), "nexvox")
	build, endBuild := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox")
	output, err := cmd.CombinedOutput()
	endBuild()
	if err != nil {
		t.Fatalf("build formal command: %v\n%s", err, output)
	}
	return bin, file, token
}

func startWorldCalibrationPeer(t *testing.T, ctx context.Context, origin, token string, i int, failures *atomic.Int64,
	dial func(context.Context, string, string) (net.Conn, error),
) (<-chan worldCalibrationFrame, func()) {
	t.Helper()
	return startWorldCalibrationPeerWithTLS(t, ctx, origin, token, i, failures, dial, nil)
}

func startWorldCalibrationPeerWithTLS(t *testing.T, ctx context.Context, origin, token string, i int, failures *atomic.Int64,
	dial func(context.Context, string, string) (net.Conn, error), secure *worldCalibrationTLS,
) (<-chan worldCalibrationFrame, func()) {
	t.Helper()
	var tlsConfig *tls.Config
	if secure != nil {
		tlsConfig = secure.config.Clone()
		tlsConfig.VerifyConnection = func(s tls.ConnectionState) error {
			if s.Version != tls.VersionTLS13 || s.NegotiatedProtocol != "http/1.1" || len(s.VerifiedChains) == 0 {
				return errors.New("unverified owned WSS handshake")
			}
			return nil
		}
		var attempted atomic.Bool
		dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			if !attempted.CompareAndSwap(false, true) {
				failures.Add(1)
				return nil, errors.New("unexpected local WSS reconnect")
			}
			conn, err := secure.dial(ctx, network, address)
			if err != nil || secure.witness == nil {
				return conn, err
			}
			if err := secure.witness.record(i, conn); err != nil {
				conn.Close()
				return nil, err
			}
			return conn, nil
		}
	}
	inbox := make(chan worldCalibrationFrame, worldCalibrationEvents+2)
	peer := sdk.NewJsonClient("ws"+strings.TrimPrefix(origin, "http")+socketPath, sdk.Config{
		Token: token, ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second, HandshakeTimeout: 2 * time.Second,
		NetDialContext: dial, TLSConfig: tlsConfig,
		Proxy: func(*http.Request) (*url.URL, error) { return nil, nil },
	})
	t.Cleanup(peer.Close)

	connected := make(chan struct{}, 1)
	peer.OnConnected(func(sdk.ConnectedEvent) { offerSDKResult(connected, struct{}{}) })
	peer.OnError(func(sdk.ErrorEvent) { failures.Add(1) })
	if secure != nil {
		peer.OnDisconnected(func(sdk.DisconnectedEvent) { failures.Add(1) })
	}
	if err := peer.Connect(); err != nil {
		t.Fatalf("peer %d did not start an SDK connection", i)
	}
	awaitSDKResult(t, ctx, connected, "calibration connect")
	sub, err := peer.NewSubscription(topic)
	if err != nil {
		t.Fatalf("peer %d did not create a World subscription", i)
	}
	accepted := make(chan bool, 1)
	sub.OnSubscribed(func(sdk.SubscribedEvent) { offerSDKResult(accepted, true) })
	sub.OnError(func(sdk.SubscriptionErrorEvent) {
		failures.Add(1)
		offerSDKResult(accepted, false)
	})
	sub.OnPublication(func(e sdk.PublicationEvent) {
		at := time.Now()
		var value struct {
			ID   string `json:"message_id"`
			Body string `json:"body"`
		}
		if json.Unmarshal(e.Data, &value) != nil || value.ID == "" {
			failures.Add(1)
			return
		}
		select {
		case inbox <- worldCalibrationFrame{value.ID, value.Body, at}:
		default:
			failures.Add(1)
		}
	})
	if err := sub.Subscribe(); err != nil || !awaitSDKResult(t, ctx, accepted, "calibration subscribe") {
		t.Fatalf("peer %d did not receive its World subscribe reply", i)
	}
	// A later command reply orders warmup after the subscribe transaction.
	// 后续命令回执确保预热发生在订阅事务之后。
	_, err = peer.Publish(ctx, topic, []byte(`{}`))
	requireSDKPermissionDenied(t, err)
	return inbox, peer.Close
}

type worldWSSWitness interface {
	record(int, net.Conn) error
	checkpoint(*testing.T, string)
}

// Linux installs the passive witness in its test-only helper.
// Linux 在专用测试辅助代码中安装被动观测器。
var newWorldWSSWitness func(*testing.T, int, netip.AddrPort, int) worldWSSWitness

type worldCalibrationTLS struct {
	endpoint netip.AddrPort
	config   *tls.Config
	client   *http.Client
	witness  worldWSSWitness
}

func (o *worldCalibrationTLS) dial(ctx context.Context, network, address string) (net.Conn, error) {
	if network != "tcp" || address != o.endpoint.String() || o.endpoint.Addr() != netip.MustParseAddr("127.0.0.1") || o.endpoint.Port() == 0 {
		return nil, errors.New("unexpected local calibration endpoint")
	}
	return (&net.Dialer{}).DialContext(ctx, "tcp4", address)
}

func (o *worldCalibrationTLS) publish(t *testing.T, ctx context.Context, token string, body []byte) string {
	t.Helper()
	// A non-rewindable body and no idempotency key prevent request replay by the HTTP transport.
	// 不可回卷的请求体和无幂等键可避免 HTTP 传输层重发请求。
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"https://"+o.endpoint.String()+worldDirectPath, io.NopCloser(bytes.NewReader(body)))
	if err != nil {
		t.Fatal("create owned calibration HTTPS request")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := o.client.Do(req)
	if err != nil {
		t.Fatal("calibration HTTPS request unconfirmed (not retried)")
	}
	defer resp.Body.Close()
	var receipt struct {
		ID     string `json:"message_id"`
		Status string `json:"status"`
	}
	if resp.StatusCode != http.StatusOK || resp.TLS == nil || resp.TLS.Version != tls.VersionTLS13 ||
		resp.TLS.NegotiatedProtocol != "http/1.1" || len(resp.TLS.VerifiedChains) == 0 ||
		json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&receipt) != nil || receipt.ID == "" || receipt.Status != "published" {
		t.Fatal("calibration HTTPS publication unconfirmed (not retried)")
	}
	return receipt.ID
}
