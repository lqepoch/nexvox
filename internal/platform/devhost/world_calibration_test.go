//go:build linux || darwin

package devhost

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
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
	if os.Getenv("NEXVOX_LOCAL_WORLD_CALIBRATION") != "1" {
		t.Skip("opt-in formal local World Class A calibration")
	}
	t.Setenv(logLevelEnv, "Low")
	const peers, events = worldCalibrationPeers, worldCalibrationEvents
	const phaseBudget = 16 * time.Second
	const period = 500 * time.Millisecond
	bin, file, token := prepareWorldCalibration(t)
	origin, stop := liveLocalCommand(t, bin, file)
	defer stop()
	defer http.DefaultClient.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(t.Context(), phaseBudget)
	defer cancel()
	inboxes := make([]<-chan worldCalibrationFrame, peers)
	var failures atomic.Int64
	setupStart := time.Now()
	for i := range inboxes {
		var closePeer func()
		inboxes[i], closePeer = startWorldCalibrationPeer(t, ctx, origin, token, i, &failures, nil)
		defer closePeer()
	}
	setup := time.Since(setupStart)

	type offered struct {
		ordinal int
		body    string
		start   time.Time
		ack     time.Duration
	}
	publish := func(periodIndex int, body string) (string, offered) {
		t.Helper()
		item := offered{ordinal: periodIndex, body: body, start: time.Now()}
		request, err := json.Marshal(struct {
			Body string `json:"body"`
		}{body})
		if err != nil || ctx.Err() != nil {
			t.Fatal("calibration publication not started")
		}
		status, receipt, _ := tradePost(t, origin, worldDirectPath, token, string(request), false)
		item.ack = time.Since(item.start)
		if status != http.StatusOK || receipt.Status != "published" || receipt.ID == "" {
			t.Fatalf("Class A publication %d unconfirmed: HTTP %d (not retried)", periodIndex, status)
		}
		return receipt.ID, item
	}
	const warmup, terminal = worldCalibrationWarmup, worldCalibrationTerminal
	warmupID, warm := publish(-1, warmup)
	for _, inbox := range inboxes {
		got := awaitSDKResult(t, ctx, inbox, "all-peer warmup")
		if got.id != warmupID || got.body != warmup {
			t.Fatal("unexpected warmup frame")
		}
	}
	warmupElapsed := time.Since(warm.start)

	timed := make(map[string]offered, events)
	acks := make([]time.Duration, 0, events)
	epoch := time.Now()
	for i := range events {
		scheduled := epoch.Add(time.Duration(i) * period)
		timer := time.NewTimer(time.Until(scheduled))
		select {
		case <-ctx.Done():
			timer.Stop()
			t.Fatal("calibration elapsed before scheduled publication")
		case <-timer.C:
		}
		id, item := publish(i, worldCalibrationBody(i))
		if _, duplicate := timed[id]; duplicate || id == warmupID {
			t.Fatal("publication identifier reused")
		}
		timed[id] = item
		acks = append(acks, item.ack)
	}

	barrierID, _ := publish(events, terminal)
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
	if len(latencies) != peers*events || failures.Load() != 0 {
		t.Fatalf("incomplete reconciliation or SDK errors: callbacks=%d errors=%d", len(latencies), failures.Load())
	}
	slices.Sort(acks)
	slices.Sort(latencies)
	t.Logf("local_only=true fixture_accounts=1 sockets=%d setup=%s warmup=1/%d warmup_elapsed=%s scheduled_publications_per_s=2 confirmed_http=%d timed_unique=%d timed_expected=%d terminal=1/%d missing=0 duplicate=0 unexpected=0 sdk_errors=0 through_terminal=true last_data_callback_since_start=%s http_p95=%s publish_start_to_callback_p95=%s",
		peers, setup, peers, warmupElapsed, len(acks), len(latencies), peers*events, peers, latest.Sub(epoch),
		acks[(95*len(acks)+99)/100-1], latencies[(95*len(latencies)+99)/100-1])
}

const (
	worldCalibrationPeers    = 32
	worldCalibrationEvents   = 8
	worldCalibrationWarmup   = "formal calibration warmup"
	worldCalibrationTerminal = "formal calibration terminal"
)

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
	inbox := make(chan worldCalibrationFrame, worldCalibrationEvents+2)
	peer := sdk.NewJsonClient("ws"+strings.TrimPrefix(origin, "http")+socketPath, sdk.Config{
		Token: token, ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second, HandshakeTimeout: 2 * time.Second,
		NetDialContext: dial,
		Proxy:          func(*http.Request) (*url.URL, error) { return nil, nil },
	})
	t.Cleanup(peer.Close)

	connected := make(chan struct{}, 1)
	peer.OnConnected(func(sdk.ConnectedEvent) { offerSDKResult(connected, struct{}{}) })
	peer.OnError(func(sdk.ErrorEvent) { failures.Add(1) })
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
