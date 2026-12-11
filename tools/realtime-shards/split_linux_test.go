//go:build linux

package shards

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
)

const childMode = "NEXVOX_LOCAL_SHARD_CHILD"
const profileEnv = "NEXVOX_LOCAL_SHARD_PROFILE"
const resourceEnv = "NEXVOX_LOCAL_SHARD_RESOURCE_EVIDENCE"

type jobSpec struct {
	Shard     int
	Peers     int
	Events    int
	Token     string
	Warmup    string
	Own       []string
	Foreign   string
	Resources bool
}

type report struct {
	Stage     string
	Shard     int
	PID       int
	Peers     int
	Delivered int
	Failures  int
	PerRoom   []int
	Resources *processEvidence `json:",omitempty"`
}

type payload struct {
	Shard, Room, Seq int
	End              bool
	Warmup           string `json:"warmup,omitempty"`
}

type workerProcess struct {
	*exec.Cmd
	stream io.ReadCloser
	read   *json.Decoder
	pid    int
	wait   sync.Once
	err    error
}

func (w *workerProcess) finish() error {
	w.wait.Do(func() { w.err = w.Wait() })
	return w.err
}

func TestSplitProcessLoopback(t *testing.T) {
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		t.Fatal(err)
	}
	// This is an explicit aggregate test budget, not an inferred host-wide FD limit.
	// 这是显式的测试总量预算，不代表推断出的全机文件描述符上限。
	wantResources := os.Getenv(resourceEnv)
	if wantResources != "" && wantResources != "1" {
		t.Fatal("invalid local resource evidence option")
	}
	request, err := parseProfile(os.Getenv(profileEnv))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := makeLayout(request, limit.Cur, aggregateFDBudget)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	jobs := make([]jobSpec, plan.workers)
	keys := make([][]channel.WorldChannelKey, plan.workers)
	subjects := make(map[string]adapter.Subject, plan.workers)
	authorized := make(map[channel.WorldChannelKey]struct{}, plan.workers*plan.rooms)
	for i := range jobs {
		keys[i] = make([]channel.WorldChannelKey, plan.rooms)
		jobs[i] = jobSpec{Shard: i, Peers: plan.peers, Events: plan.events, Token: newShardToken(t), Warmup: newShardToken(t), Own: make([]string, plan.rooms), Resources: wantResources == "1"}
		for room := range keys[i] {
			key, topic := fixtureTopic(t, i, room)
			keys[i][room], jobs[i].Own[room] = key, topic
			authorized[key] = struct{}{}
		}
		subjects[jobs[i].Token] = adapter.Subject{TenantID: keys[i][0].Tenant().String(), ExpiresAt: time.Now().Add(time.Minute)}
	}
	for i := range jobs {
		jobs[i].Foreign = jobs[(i+1)%len(jobs)].Own[0]
	}
	rt, err := adapter.New(adapter.Config{
		Authenticate: func(_ context.Context, token string) (adapter.Subject, error) {
			secret, peer, split := strings.Cut(token, ":")
			s, ok := subjects[secret]
			id, err := strconv.Atoi(peer)
			if !split || !ok || err != nil || id < 0 || id >= plan.peers || peer != strconv.Itoa(id) {
				return s, errors.New("wrong worker capability")
			}
			s.UserID = "local-shard-peer-" + peer
			return s, nil
		},
		AuthorizeSubscribe: func(_ context.Context, _ adapter.Subject, key channel.WorldChannelKey) error {
			if _, ok := authorized[key]; !ok {
				return errors.New("unexpected fixture channel")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop, finish := context.WithTimeout(context.Background(), 2*time.Second)
		defer finish()
		if err := rt.Shutdown(stop); err != nil {
			t.Error(err)
		}
	})
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	host := &http.Server{Handler: rt, ReadHeaderTimeout: time.Second}
	go func() { _ = host.Serve(listener) }()
	t.Cleanup(func() { _ = host.Close() })
	addressFD, err := listener.File()
	if err != nil {
		t.Fatal(err)
	}
	defer addressFD.Close()

	setup := time.Now()
	workers := make([]*workerProcess, 0, plan.workers)
	for _, job := range jobs {
		workers = append(workers, beginWorker(ctx, t, addressFD, job))
	}
	_ = addressFD.Close()
	for i, w := range workers {
		r := readReport(t, w, "subscribed", i)
		if r.Peers != plan.peers || r.Delivered != 0 || r.Failures != 0 {
			t.Fatalf("bad readiness: %+v", r)
		}
	}
	setupElapsed := time.Since(setup)
	warmStarted := time.Now()
	verifySplitWarmup(ctx, t, rt, workers, keys, jobs)
	warmElapsed := time.Since(warmStarted)
	var coordinatorBefore processSample
	if wantResources == "1" {
		coordinatorBefore = sampleOwnProcess()
	}

	run := time.Now()
	slot := 0
	for seq := range plan.events {
		for i, rooms := range keys {
			for room, key := range rooms {
				if plan.rate > 0 {
					at := run.Add(time.Duration(slot) * time.Second / time.Duration(plan.rate))
					if !awaitSlot(ctx, at) {
						t.Fatal(ctx.Err())
					}
				}
				sendLocal(t, ctx, rt, key, payload{Shard: i, Room: room, Seq: seq})
				slot++
			}
		}
	}
	for i, rooms := range keys {
		for room, key := range rooms {
			sendLocal(t, ctx, rt, key, payload{Shard: i, Room: room, Seq: plan.events, End: true})
		}
	}
	got := 0
	for i, w := range workers {
		r := readReport(t, w, "done", i)
		if r.Peers != plan.peers || r.Delivered != plan.peers*plan.events || r.Failures != 0 || len(r.PerRoom) != plan.rooms {
			t.Fatalf("unexpected worker accounting: %+v", r)
		}
		for room, delivered := range r.PerRoom {
			if want := peersInRoom(plan.peers, plan.rooms, room) * plan.events; delivered != want {
				t.Fatalf("worker %d room %d delivered %d/%d", i, room, delivered, want)
			}
		}
		t.Logf("worker=%d PID=%d peers=%d deliveries=%d by room: %v", i, r.PID, r.Peers, r.Delivered, r.PerRoom)
		got += r.Delivered
	}
	elapsed := time.Since(run)
	if wantResources == "1" {
		reportResources(t, "coordinator", os.Getpid(), processEvidence{coordinatorBefore, sampleOwnProcess()}, plan.totalPeers+1)
		for i, w := range workers {
			r := readReport(t, w, "resources", i)
			if r.Peers != plan.peers || r.Resources == nil {
				t.Fatalf("missing resource evidence from worker %d", i)
			}
			reportResources(t, "worker", r.PID, *r.Resources, plan.peers)
		}
	}
	for _, w := range workers {
		if _, err := io.Copy(io.Discard, w.stream); err != nil {
			t.Fatal(err)
		}
		if err := w.finish(); err != nil {
			t.Fatal(err)
		}
	}
	if got != plan.expected {
		t.Fatalf("delivered %d/%d", got, plan.expected)
	}
	t.Logf("split localhost: coordinator pid=%d workers=%d clients=%d rooms=%d publications=%d configured rate=%d/s actual=%d/%d; FD plan coordinator=%d each-worker=%d aggregate=%d, soft limit=%d; subscribe ACKs=%s separate warmup=%s delivery reconciliation=%s observed=%.2f deliveries/s",
		os.Getpid(), len(workers), plan.totalPeers, plan.rooms*plan.workers, slot, plan.rate, got, plan.expected,
		plan.serverFDs, plan.workerFDs, plan.aggregateFDs, limit.Cur, setupElapsed, warmElapsed, elapsed, float64(got)/elapsed.Seconds())
}

func awaitSlot(ctx context.Context, at time.Time) bool {
	timer := time.NewTimer(time.Until(at))
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func fixtureTopic(t *testing.T, shard, roomIndex int) (channel.WorldChannelKey, string) {
	t.Helper()
	tenant, _ := channel.ParseTenantID("proof-shard-" + strconv.Itoa(shard))
	world, _ := channel.ParseWorldID("fixture")
	room, _ := channel.ParseChannelID("benchmark-" + strconv.Itoa(roomIndex))
	key, err := channel.NewWorldChannelKey(tenant, world, room)
	if err != nil {
		t.Fatal(err)
	}
	name, err := adapter.WorldTopic(key)
	if err != nil {
		t.Fatal(err)
	}
	return key, name
}

func newShardToken(t *testing.T) string {
	t.Helper()
	var entropy [24]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(entropy[:])
}

func beginWorker(ctx context.Context, t *testing.T, listener *os.File, job jobSpec) *workerProcess {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestLocalShardWorker$")
	cmd.Env = append(os.Environ(), childMode+"=1")
	cmd.ExtraFiles = []*os.File{listener}
	cmd.Stdin, cmd.Stderr = bytes.NewReader(data), os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		out.Close()
		t.Fatal(err)
	}
	w := &workerProcess{Cmd: cmd, stream: out, read: json.NewDecoder(out), pid: cmd.Process.Pid}
	t.Cleanup(func() {
		_ = w.Process.Kill()
		_ = w.stream.Close()
		_ = w.finish()
	})
	return w
}

func readReport(t *testing.T, w *workerProcess, stage string, shard int) report {
	t.Helper()
	var actual report
	if err := w.read.Decode(&actual); err != nil {
		t.Fatalf("worker %d %s: %v", shard, stage, err)
	}
	if actual.Stage != stage || actual.Shard != shard || actual.PID != w.pid || actual.PID == os.Getpid() {
		t.Fatalf("worker identity/stage mismatch: %+v", actual)
	}
	return actual
}

func sendLocal(t *testing.T, ctx context.Context, rt *adapter.Adapter, key channel.WorldChannelKey, p payload) {
	t.Helper()
	data, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Publish(ctx, key, data); err != nil {
		t.Fatal(err)
	}
}

func TestLocalShardWorker(t *testing.T) {
	if os.Getenv(childMode) != "1" {
		t.Skip("subprocess entry for TestSplitProcessLoopback")
	}
	var spec jobSpec
	if err := json.NewDecoder(io.LimitReader(os.Stdin, 8192)).Decode(&spec); err != nil {
		t.Fatal(err)
	}
	if spec.Shard < 0 || spec.Shard >= maxWorkers || spec.Peers < 1 || spec.Peers > maxPeers/2 ||
		spec.Events < 1 || spec.Events > maxEvents || len(spec.Token) != 48 || len(spec.Warmup) != 48 || spec.Warmup == spec.Token ||
		len(spec.Own) < 1 || len(spec.Own) > min(maxRooms, spec.Peers) || spec.Foreign == "" {
		t.Fatal("invalid inherited control plan")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	addr := inheritedLoopback(t)
	peers := make([]*wirePeer, spec.Peers)
	for i := range peers {
		p := dialPeer(ctx, t, addr)
		t.Cleanup(func() { _ = p.conn.Close() })
		p.command(ctx, t, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: spec.Token + ":" + strconv.Itoa(i)}}, true)
		p.command(ctx, t, &protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: spec.Own[i%len(spec.Own)]}}, true)
		// Fence synchronous upstream setup before the one warmup frame.
		// 在唯一预热帧之前确认上游同步订阅设置已完成。
		p.command(ctx, t, &protocol.Command{Id: 3, Subscribe: &protocol.SubscribeRequest{Channel: spec.Foreign}}, false)
		peers[i] = p
	}
	output := json.NewEncoder(os.Stdout)
	if err := output.Encode(report{Stage: "subscribed", Shard: spec.Shard, PID: os.Getpid(), Peers: len(peers)}); err != nil {
		t.Fatal(err)
	}
	warmed := witnessSplitWarmup(ctx, t, peers, spec)
	var before processSample
	if spec.Resources {
		before = sampleOwnProcess()
	}
	if err := output.Encode(report{Stage: "warmed", Shard: spec.Shard, PID: os.Getpid(), Peers: len(peers), PerRoom: warmed}); err != nil {
		t.Fatal(err)
	}
	var readers sync.WaitGroup
	type peerResult struct {
		room int
		err  error
	}
	results := make(chan peerResult, len(peers))
	for i, p := range peers {
		room := i % len(spec.Own)
		readers.Go(func() { results <- peerResult{room, p.reconcile(ctx, spec, room)} })
	}
	readers.Wait()
	close(results)
	got, failed := 0, 0
	perRoom := make([]int, len(spec.Own))
	for result := range results {
		if result.err != nil {
			failed++
			t.Error(result.err)
		} else {
			got += spec.Events
			perRoom[result.room] += spec.Events
		}
	}
	if err := output.Encode(report{Stage: "done", Shard: spec.Shard, PID: os.Getpid(), Peers: len(peers), Delivered: got, Failures: failed, PerRoom: perRoom}); err != nil {
		t.Fatal(err)
	}
	if spec.Resources {
		evidence := processEvidence{before, sampleOwnProcess()}
		if err := output.Encode(report{Stage: "resources", Shard: spec.Shard, PID: os.Getpid(), Peers: len(peers), Resources: &evidence}); err != nil {
			t.Fatal(err)
		}
	}
}

func inheritedLoopback(t *testing.T) string {
	t.Helper()
	file := os.NewFile(3, "coordinator-listener")
	if file == nil {
		t.Fatal("missing inherited listener")
	}
	l, err := net.FileListener(file)
	_ = file.Close()
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	addr, err := checkOwnedAddress(l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return addr
}

func checkOwnedAddress(raw string) (string, error) {
	addr, err := netip.ParseAddrPort(raw)
	if err != nil || addr.Addr() != netip.MustParseAddr("127.0.0.1") || addr.Port() == 0 {
		return "", errors.New("inherited endpoint must be an owned IPv4 loopback listener")
	}
	return addr.String(), nil
}

func TestOwnedAddressRejectsNonLoopbackOrAmbiguousTargets(t *testing.T) {
	for _, raw := range []string{"0.0.0.0:6000", "127.0.0.1:0", "localhost:6000", "192.0.2.1:6000", "[::1]:6000", "127.0.0.2:6000"} {
		if _, err := checkOwnedAddress(raw); err == nil {
			t.Errorf("unsafe address accepted: %s", raw)
		}
	}
}

type wirePeer struct {
	conn    *websocket.Conn
	decoder *protocol.JSONReplyDecoder
}

func dialPeer(ctx context.Context, t *testing.T, addr string) *wirePeer {
	t.Helper()
	d := websocket.Dialer{
		HandshakeTimeout: time.Second,
		Subprotocols:     []string{"centrifuge-json"},
		NetDialContext: func(dc context.Context, network, target string) (net.Conn, error) {
			if target != addr {
				return nil, errors.New("dial refused outside inherited endpoint")
			}
			return (&net.Dialer{Timeout: time.Second}).DialContext(dc, network, target)
		},
	}
	c, _, err := d.DialContext(ctx, "ws://"+addr, nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.Subprotocol() != "centrifuge-json" {
		c.Close()
		t.Fatal("stock Centrifuge JSON protocol was not negotiated")
	}
	c.SetReadLimit(32 * 1024)
	return &wirePeer{conn: c}
}

func (p *wirePeer) command(ctx context.Context, t *testing.T, cmd *protocol.Command, allow bool) {
	t.Helper()
	deadline, _ := ctx.Deadline()
	if err := p.conn.SetWriteDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	data, err := protocol.NewJSONCommandEncoder().Encode(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.conn.WriteMessage(websocket.TextMessage, data); err != nil {
		t.Fatal(err)
	}
	r, err := p.next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if r.Id != cmd.Id || (r.Error == nil) != allow || (!allow && r.Error.Code != centrifuge.ErrorPermissionDenied.Code) {
		t.Fatalf("command reply mismatch: %v", r)
	}
}

func (p *wirePeer) next(ctx context.Context) (*protocol.Reply, error) {
	deadline, _ := ctx.Deadline()
	if err := p.conn.SetReadDeadline(deadline); err != nil {
		return nil, err
	}
	for {
		if p.decoder != nil {
			if r, err := p.decoder.Decode(); !errors.Is(err, io.EOF) {
				return r, err
			}
		}
		kind, data, err := p.conn.ReadMessage()
		if err != nil {
			return nil, err
		}
		if kind != websocket.TextMessage {
			return nil, errors.New("unexpected frame kind")
		}
		p.decoder = protocol.NewJSONReplyDecoder(data)
	}
}

func (p *wirePeer) reconcile(ctx context.Context, spec jobSpec, room int) error {
	seen := make([]bool, spec.Events)
	got := 0
	for {
		reply, err := p.next(ctx)
		if err != nil {
			return err
		}
		if reply.Push == nil || reply.Push.Pub == nil || reply.Push.Channel != spec.Own[room] {
			return errors.New("unexpected or foreign publication")
		}
		var message payload
		if err := json.Unmarshal(reply.Push.Pub.Data, &message); err != nil || (message.Shard != spec.Shard || message.Room != room) {
			return errors.New("unexpected shard payload")
		}
		if message.Warmup != "" {
			return errors.New("unexpected repeated or late warmup in measured phase")
		}
		if message.End {
			if message.Seq != spec.Events || got != spec.Events {
				return fmt.Errorf("terminal frame with %d/%d unique publications", got, spec.Events)
			}
			return nil
		}
		if message.Seq < 0 || message.Seq >= spec.Events || seen[message.Seq] {
			return fmt.Errorf("duplicate or invalid sequence %d", message.Seq)
		}
		seen[message.Seq] = true
		got++
	}
}
