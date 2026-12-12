// The realtime-load command measures fixed-duration, synthetic Centrifuge traffic on loopback.
// realtime-load 命令仅在回环地址测量限定时长的 Centrifuge 合成流量。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	sdk "github.com/centrifugal/centrifuge-go"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/platform/standalone"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
)

const (
	maxConnections = 10_000
	maxDeliveries  = 250_000
	setupBudget    = 35 * time.Second
	drainBudget    = 5 * time.Second
	syntheticToken = "nexvox-local-capacity-fixture:"
)

type profile struct {
	connections int
	rooms       int
	rate        int
	duration    time.Duration
	parallel    int

	// Test fixtures may provide the process recorder; the CLI always leaves it nil.
	// 测试验证可注入进程记录器；命令行始终不设置此字段。
	diagnostics adapter.DiagnosticRecorder
}

type roomPlan struct {
	key   channel.WorldChannelKey
	topic string
	peers int
	sends int
}

type result struct {
	Warmup *warmupReport `json:"warmup,omitempty"`

	Status                   string         `json:"status"`
	Error                    string         `json:"error,omitempty"`
	Scope                    string         `json:"scope"`
	Platform                 string         `json:"platform"`
	CPUs                     int            `json:"logical_cpus"`
	Go                       string         `json:"go"`
	Server                   string         `json:"centrifuge_server"`
	SDK                      string         `json:"centrifuge_go_sdk"`
	FDLimit                  uint64         `json:"open_file_soft_limit,omitempty"`
	Requested                int            `json:"requested_connections"`
	Established              int            `json:"established_subscriptions"`
	Workers                  int            `json:"setup_workers"`
	Rooms                    int            `json:"rooms"`
	OfferedPerSecond         int            `json:"offered_publications_per_second"`
	OfferedDurationSeconds   float64        `json:"offered_duration_seconds"`
	SuccessfulPublishes      int            `json:"successful_publications"`
	PublishCallMS            *publishTiming `json:"publish_call_ms,omitempty"`
	ExpectedDeliveries       int            `json:"expected_deliveries"`
	ObservedDeliveries       int64          `json:"observed_unique_deliveries"`
	PeersCompleted           int            `json:"peers_reconciled"`
	Missing                  int64          `json:"missing_deliveries"`
	Duplicate                int64          `json:"duplicates"`
	Foreign                  int64          `json:"unexpected_deliveries"`
	ClientErrors             int64          `json:"sdk_errors"`
	SetupMS                  float64        `json:"setup_ms"`
	DeliveryWindowMS         float64        `json:"delivery_window_ms"`
	DeliveryPerSecond        float64        `json:"observed_deliveries_per_second,omitempty"`
	ScheduledToCallbackMS    latencyReport  `json:"scheduled_to_callback_ms"`
	PublishStartToCallbackMS latencyReport  `json:"publish_start_to_callback_ms"`
	MaxSchedulingLagMS       float64        `json:"max_scheduling_lag_ms"`
}

type latencyReport struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
}

type publication struct {
	Warmup    string `json:"warmup,omitempty"`
	Attempt   int    `json:"attempt,omitempty"`
	Room      int    `json:"room"`
	Sequence  int    `json:"sequence"`
	Scheduled int64  `json:"scheduled_ns"`
	Sent      int64  `json:"sent_ns"`
	End       bool   `json:"end,omitempty"`
}

type sample struct{ planned, sent time.Duration }
type sampleStats struct {
	observed atomic.Int64
	dupes    atomic.Int64
	foreign  atomic.Int64
	sdkErrs  atomic.Int64
}

type peerReport struct {
	samples []sample
	err     error
}

func main() {
	var cfg profile
	flag.IntVar(&cfg.connections, "connections", 128, "loopback clients (1–10000)")
	flag.IntVar(&cfg.rooms, "rooms", 4, "synthetic rooms (1–64)")
	flag.IntVar(&cfg.rate, "rate", 20, "global publications per second (1–100)")
	flag.DurationVar(&cfg.duration, "duration", 3*time.Second, "offered load window (1s–10s)")
	flag.IntVar(&cfg.parallel, "setup-workers", 32, "concurrent setup workers (1–64)")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "no positional arguments or network targets are accepted")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	report, err := measure(ctx, cfg)
	report.Status = "passed"
	if err != nil {
		report.Status, report.Error = "failed", err.Error()
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(report); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err != nil {
		os.Exit(1)
	}
}

func measure(parent context.Context, cfg profile) (result, error) {
	return measureWithBroker(parent, cfg, nil)
}

func measureWithBroker(parent context.Context, cfg profile, attach adapter.BrokerAttachment) (res result, retErr error) {
	if attach != nil && cfg.connections > 32 {
		return res, errors.New("broker-backed fixture is limited to 32 loopback peers")
	}
	res = result{
		Scope:    "ephemeral IPv4 localhost, same process, JSON WS, in-memory broker, no TLS",
		Platform: runtime.GOOS + "/" + runtime.GOARCH, Go: runtime.Version(), CPUs: runtime.NumCPU(),
		Server: moduleVersion("github.com/centrifugal/centrifuge"), SDK: moduleVersion("github.com/centrifugal/centrifuge-go"),
		Requested: cfg.connections, Rooms: cfg.rooms, Workers: cfg.parallel,
		OfferedPerSecond: cfg.rate, OfferedDurationSeconds: cfg.duration.Seconds(),
	}
	if attach != nil {
		res.Scope = "ephemeral IPv4 localhost, same process, JSON WS, attached broker, no TLS"
	}
	rooms, totalSends, expected, err := prepare(cfg)
	if err != nil {
		return res, err
	}
	res.ExpectedDeliveries = expected
	warmup, err := newWarmupState(len(rooms), cfg.connections)
	if err != nil {
		return res, err
	}
	res.Missing = int64(expected)
	res.FDLimit, err = checkDescriptors(cfg.connections)
	if err != nil {
		return res, err
	}
	ctx, cancel := context.WithTimeout(parent, setupBudget+cfg.duration+2*drainBudget)
	defer cancel()
	tenant, err := channel.ParseTenantID("capacity-fixture")
	if err != nil {
		return res, err
	}
	roomTopics := make(map[channel.WorldChannelKey]struct{}, len(rooms))
	for _, room := range rooms {
		roomTopics[room.key] = struct{}{}
	}
	server, err := standalone.Start(ctx, standalone.Config{
		ListenAddress: "127.0.0.1:0", DrainTimeout: drainBudget,
	}, adapter.Config{
		AttachBroker: attach,
		Diagnostics:  cfg.diagnostics,
		Authenticate: func(_ context.Context, token string) (adapter.Subject, error) {
			rawID, fixture := strings.CutPrefix(token, syntheticToken)
			id, err := strconv.Atoi(rawID)
			if !fixture || err != nil || id < 0 || id >= cfg.connections || rawID != strconv.Itoa(id) {
				return adapter.Subject{}, errors.New("invalid synthetic token")
			}
			return adapter.Subject{TenantID: tenant.String(), UserID: "capacity-user-" + rawID, ExpiresAt: time.Now().Add(2 * time.Minute)}, nil
		},
		AuthorizeSubscribe: func(_ context.Context, _ adapter.Subject, key channel.WorldChannelKey) error {
			if _, ok := roomTopics[key]; !ok {
				return errors.New("unexpected synthetic channel")
			}
			return nil
		},
	})
	if err != nil {
		return res, err
	}
	defer func() {
		cancel()
		retErr = errors.Join(retErr, server.Wait())
	}()
	endpoint := server.Addr().String()
	clients := make([]*sdk.Client, cfg.connections)
	var stopClients sync.WaitGroup
	defer func() {
		jobs := make(chan *sdk.Client, len(clients))
		for _, c := range clients {
			if c != nil {
				jobs <- c
			}
		}
		close(jobs)
		for range min(cfg.parallel, len(clients)) {
			stopClients.Go(func() {
				for c := range jobs {
					c.Close()
				}
			})
		}
		stopClients.Wait()
	}()

	clock := time.Now()
	setupStart := time.Now()
	setupCtx, stopSetup := context.WithTimeout(ctx, setupBudget)
	defer stopSetup()
	done := make(chan peerReport, cfg.connections)
	clientError := make(chan error, 1)
	var stats sampleStats
	var established atomic.Int64
	defer func() {
		res.Established = int(established.Load())
		res.ObservedDeliveries = stats.observed.Load()
		res.Duplicate = stats.dupes.Load()
		res.Foreign = stats.foreign.Load()
		res.ClientErrors = stats.sdkErrs.Load()
		res.Missing = int64(expected) - res.ObservedDeliveries
	}()
	reportFailure := func(err error) {
		select {
		case clientError <- err:
		default:
		}
		stopSetup()
	}
	reportClientError := func(err error) {
		stats.sdkErrs.Add(1)
		reportFailure(err)
	}

	queue := make(chan int, len(clients))
	for id := range clients {
		queue <- id
	}
	close(queue)
	var setup sync.WaitGroup
	for range min(cfg.parallel, len(clients)) {
		setup.Go(func() {
			for id := range queue {
				if setupCtx.Err() != nil {
					return
				}
				roomIndex := id % len(rooms)
				c, ready, err := makePeer(ctx, endpoint, rooms[roomIndex], roomIndex, id, clock, warmup, &stats, done, reportClientError, reportFailure)
				clients[id] = c
				if err != nil {
					reportClientError(err)
					return
				}
				select {
				case <-ready:
					established.Add(1)
				case <-setupCtx.Done():
					return
				}
			}
		})
	}
	setup.Wait()
	res.SetupMS = milliseconds(time.Since(setupStart))
	if err := firstError(clientError); err != nil {
		return res, err
	}
	if n := established.Load(); n != int64(cfg.connections) {
		return res, fmt.Errorf("subscription setup stopped at %d/%d: %w", n, cfg.connections, setupCtx.Err())
	}

	warmed, err := warmup.await(setupCtx, rooms, clientError, func(ctx context.Context, index int, marker publication) error {
		return publish(ctx, server, rooms[index].key, marker)
	})
	res.Warmup = &warmed
	if err != nil {
		return res, err
	}

	epoch := time.Now()
	sequences := make([]int, len(rooms))
	publishSamples := make([]time.Duration, 0, totalSends)
	defer func() { res.PublishCallMS = summarizePublishTiming(publishSamples) }()
	defer func() {
		elapsed := time.Since(epoch)
		res.DeliveryWindowMS = milliseconds(elapsed)
		if elapsed > 0 {
			res.DeliveryPerSecond = float64(stats.observed.Load()) / elapsed.Seconds()
		}
	}()
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for slot := range totalSends {
		target := epoch.Add(time.Duration(slot) * time.Second / time.Duration(cfg.rate))
		if wait := time.Until(target); wait > 0 {
			timer.Reset(wait)
			select {
			case <-timer.C:
			case err := <-clientError:
				return res, err
			case <-ctx.Done():
				return res, ctx.Err()
			}
		}
		r := slot % len(rooms)
		now := time.Now()
		res.MaxSchedulingLagMS = max(res.MaxSchedulingLagMS, milliseconds(now.Sub(target)))
		p := publication{Room: r, Sequence: sequences[r], Scheduled: target.Sub(clock).Nanoseconds(), Sent: now.Sub(clock).Nanoseconds()}
		publishStarted := time.Now()
		if err := publish(ctx, server, rooms[r].key, p); err != nil {
			return res, err
		}
		publishSamples = append(publishSamples, time.Since(publishStarted))
		sequences[r]++
		res.SuccessfulPublishes++
	}
	for r, room := range rooms {
		if err := publish(ctx, server, room.key, publication{Room: r, Sequence: room.sends, End: true}); err != nil {
			return res, err
		}
	}

	reconcile, stopReconcile := context.WithTimeout(ctx, drainBudget)
	defer stopReconcile()
	planned := make([]time.Duration, 0, expected)
	sent := make([]time.Duration, 0, expected)
	for range clients {
		select {
		case receipt := <-done:
			if receipt.err != nil {
				return res, receipt.err
			}
			res.PeersCompleted++
			for _, timing := range receipt.samples {
				planned = append(planned, timing.planned)
				sent = append(sent, timing.sent)
			}
		case err := <-clientError:
			return res, err
		case <-reconcile.Done():
			return res, fmt.Errorf("delivery reconciliation timed out at %d/%d observed: %w", stats.observed.Load(), expected, reconcile.Err())
		}
	}
	if err := firstError(clientError); err != nil {
		return res, err
	}
	if len(sent) != expected {
		return res, fmt.Errorf("expected %d delivery samples, got %d", expected, len(sent))
	}
	res.ScheduledToCallbackMS, res.PublishStartToCallbackMS = latencies(planned), latencies(sent)
	return res, nil
}

func makePeer(ctx context.Context, local string, room roomPlan, index, peerID int, start time.Time, warmup *warmupState, stats *sampleStats,
	result chan<- peerReport, reportError, reportFailure func(error),
) (*sdk.Client, <-chan struct{}, error) {
	c := sdk.NewJsonClient("ws://"+local+standalone.WebSocketPath, sdk.Config{
		Token: syntheticToken + strconv.Itoa(peerID), HandshakeTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second,
		MinReconnectDelay: time.Minute, MaxReconnectDelay: time.Minute,
		Proxy: func(*http.Request) (*url.URL, error) { return nil, nil },
		NetDialContext: func(dialCtx context.Context, network, address string) (net.Conn, error) {
			if address != local {
				return nil, errors.New("dial denied: endpoint is not the owned localhost listener")
			}
			return (&net.Dialer{Timeout: 2 * time.Second}).DialContext(dialCtx, network, address)
		},
	})
	c.OnError(func(e sdk.ErrorEvent) { reportError(e.Error) })
	c.OnDisconnected(func(e sdk.DisconnectedEvent) {
		if ctx.Err() == nil && e.Code != 0 {
			reportError(fmt.Errorf("SDK disconnected: code %d", e.Code))
		}
	})
	s, err := c.NewSubscription(room.topic)
	if err != nil {
		return c, nil, err
	}
	ready := make(chan struct{})
	var readyOnce sync.Once
	s.OnSubscribed(func(sdk.SubscribedEvent) { readyOnce.Do(func() { close(ready) }) })
	s.OnError(func(e sdk.SubscriptionErrorEvent) { reportError(e.Error) })
	var finish, warmOnce sync.Once
	seen := make([]bool, room.sends)
	samples := make([]sample, 0, room.sends)
	s.OnPublication(func(e sdk.PublicationEvent) {
		now := time.Since(start)
		send := func(err error) {
			finish.Do(func() { result <- peerReport{samples, err} })
		}
		var p publication
		if err := json.Unmarshal(e.Data, &p); err != nil || p.Room != index {
			err := errors.New("unexpected room or malformed synthetic payload")
			stats.foreign.Add(1)
			reportFailure(err)
			send(err)
			return
		}
		if p.Warmup != "" || p.Attempt != 0 {
			if !warmup.mark(index, p, &warmOnce) {
				err := errors.New("unexpected, foreign or malformed warmup marker")
				stats.foreign.Add(1)
				reportFailure(err)
				send(err)
			}
			return
		}
		if p.End {
			if p.Sequence != room.sends || len(samples) != room.sends {
				send(fmt.Errorf("room %d terminal frame after %d/%d unique deliveries", index, len(samples), room.sends))
			} else {
				send(nil)
			}
			return
		}
		if p.Sequence < 0 || p.Sequence >= len(seen) || p.Scheduled <= 0 || p.Sent < p.Scheduled || time.Duration(p.Sent) > now {
			stats.foreign.Add(1)
			send(errors.New("unexpected sequence or invalid timing"))
			return
		}
		if seen[p.Sequence] {
			stats.dupes.Add(1)
			send(fmt.Errorf("duplicate publication %d in room %d", p.Sequence, index))
			return
		}
		seen[p.Sequence] = true
		samples = append(samples, sample{now - time.Duration(p.Scheduled), now - time.Duration(p.Sent)})
		stats.observed.Add(1)
	})
	if err := s.Subscribe(); err != nil {
		return c, nil, err
	}
	return c, ready, c.Connect()
}

func prepare(cfg profile) ([]roomPlan, int, int, error) {
	if cfg.connections < 1 || cfg.connections > maxConnections || cfg.rooms < 1 || cfg.rooms > min(64, cfg.connections) ||
		cfg.rate < 1 || cfg.rate > 100 || cfg.duration < time.Second || cfg.duration > 10*time.Second ||
		cfg.parallel < 1 || cfg.parallel > 64 {
		return nil, 0, 0, errors.New("parameters exceed the synthetic runner bounds")
	}
	total := int(int64(cfg.rate) * int64(cfg.duration) / int64(time.Second))
	if total < cfg.rooms {
		return nil, 0, 0, errors.New("publish window must include at least one data event in every room")
	}
	tenant, _ := channel.ParseTenantID("capacity-fixture")
	world, _ := channel.ParseWorldID("local")
	rooms := make([]roomPlan, cfg.rooms)
	expected := 0
	for idx := range rooms {
		id, err := channel.ParseChannelID("room-" + strconv.Itoa(idx))
		if err != nil {
			return nil, 0, 0, err
		}
		key, err := channel.NewWorldChannelKey(tenant, world, id)
		if err != nil {
			return nil, 0, 0, err
		}
		topic, err := adapter.WorldTopic(key)
		if err != nil {
			return nil, 0, 0, err
		}
		peers := (cfg.connections + cfg.rooms - 1 - idx) / cfg.rooms
		sends := (total + cfg.rooms - 1 - idx) / cfg.rooms
		rooms[idx] = roomPlan{key, topic, peers, sends}
		expected += peers * sends
	}
	if expected > maxDeliveries {
		return nil, 0, 0, fmt.Errorf("profile expects %d deliveries; isolated-run cap is %d", expected, maxDeliveries)
	}
	return rooms, total, expected, nil
}

func publish(ctx context.Context, server *standalone.Server, key channel.WorldChannelKey, p publication) error {
	data, err := json.Marshal(p)
	if err != nil {
		return err
	}
	return server.Publish(ctx, key, data)
}

func firstError(ch <-chan error) error {
	select {
	case err := <-ch:
		return err
	default:
		return nil
	}
}

func latencies(samples []time.Duration) latencyReport {
	slices.Sort(samples)
	at := func(percent int) float64 { return milliseconds(samples[(len(samples)*percent+99)/100-1]) }
	return latencyReport{P50: at(50), P95: at(95), P99: at(99), Max: at(100)}
}

func milliseconds(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func moduleVersion(path string) string {
	bi, ok := debug.ReadBuildInfo()
	if ok {
		for _, dep := range bi.Deps {
			if dep.Path == path {
				return dep.Version
			}
		}
	}
	return "unknown"
}
