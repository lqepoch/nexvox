//go:build linux

package shards

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
)

const splitWarmupBudget = 3 * time.Second

func verifySplitWarmup(ctx context.Context, t *testing.T, host *adapter.Adapter, workers []*workerProcess, keys [][]channel.WorldChannelKey, jobs []jobSpec) {
	t.Helper()
	stage, cancel := context.WithTimeout(ctx, splitWarmupBudget)
	defer cancel()
	// Discard the subprocesses if a blocked report read outlives the warmup budget.
	// 若预热报告读取超过期限，终止测试子进程。
	stopWatch := splitStageWatchdog(stage, func() {
		for _, w := range workers {
			_ = w.Process.Kill()
		}
	})
	defer stopWatch()
	for shard, rooms := range keys {
		for room, key := range rooms {
			sendLocal(t, stage, host, key, payload{Shard: shard, Room: room, Warmup: jobs[shard].Warmup})
		}
	}
	for shard, w := range workers {
		report := readReport(t, w, "warmed", shard)
		if !validWarmupReport(report, jobs[shard]) {
			t.Fatalf("wrong warmup peer counts: %+v", report)
		}
	}
	if !stopWatch() {
		t.Fatal("warmup watchdog expired before measurement")
	}
}

// A successful disarm guarantees the kill callback did not start. If the
// callback started, join it before returning failure to the coordinator.
// 成功解除监视表示终止回调从未启动；若已启动，等待其结束后再报告失败。
func splitStageWatchdog(ctx context.Context, kill func()) func() bool {
	finished := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(finished)
		kill()
	})
	var once sync.Once
	var disarmed bool
	return func() bool {
		once.Do(func() {
			disarmed = stop()
			if !disarmed {
				<-finished
			}
		})
		return disarmed && ctx.Err() == nil
	}
}

func validWarmupReport(r report, job jobSpec) bool {
	if r.Peers != job.Peers || r.Delivered != 0 || r.Failures != 0 || len(r.PerRoom) != len(job.Own) {
		return false
	}
	for room, n := range r.PerRoom {
		if n != peersInRoom(job.Peers, len(job.Own), room) {
			return false
		}
	}
	return true
}

func witnessSplitWarmup(ctx context.Context, t *testing.T, peers []*wirePeer, spec jobSpec) []int {
	t.Helper()
	// Workers may subscribe at different speeds. Use their original whole-job
	// deadline until the coordinator starts the common stage for every worker.
	// 各子进程订阅速度不同；协调器统一启动预热前，仅沿用子进程原有的整任务时限。
	type result struct {
		room int
		err  error
	}
	output := make(chan result, len(peers))
	var readers sync.WaitGroup
	for i, peer := range peers {
		room := i % len(spec.Own)
		readers.Go(func() {
			reply, err := peer.next(ctx)
			if err == nil {
				err = checkSplitWarmup(reply, spec, room)
			}
			output <- result{room, err}
		})
	}
	readers.Wait()
	close(output)
	perRoom := make([]int, len(spec.Own))
	for r := range output {
		if r.err != nil {
			t.Errorf("warmup peer in room %d: %v", r.room, r.err)
			continue
		}
		perRoom[r.room]++
	}
	if t.Failed() {
		t.FailNow()
	}
	return perRoom
}

func checkSplitWarmup(reply *protocol.Reply, spec jobSpec, room int) error {
	if reply == nil || reply.Id != 0 || reply.Error != nil || reply.Push == nil || reply.Push.Pub == nil || reply.Push.Channel != spec.Own[room] {
		return errors.New("unexpected or foreign warmup frame")
	}
	var got payload
	want := payload{Shard: spec.Shard, Room: room, Warmup: spec.Warmup}
	if err := json.Unmarshal(reply.Push.Pub.Data, &got); err != nil || got != want {
		return errors.New("unexpected scoped warmup payload")
	}
	return nil
}

func TestSplitWarmupValidation(t *testing.T) {
	spec := jobSpec{Shard: 1, Peers: 5, Own: []string{"room-a", "room-b"}, Warmup: "local-marker"}
	if !validWarmupReport(report{Peers: 5, PerRoom: []int{3, 2}}, spec) ||
		validWarmupReport(report{Peers: 5, PerRoom: []int{3, 1}}, spec) ||
		validWarmupReport(report{Peers: 5, PerRoom: []int{3, 2}, Delivered: 5}, spec) {
		t.Fatal("all peer witnesses must be accounted separately from data")
	}
	actual := &protocol.Reply{Push: &protocol.Push{Channel: "room-b", Pub: &protocol.Publication{Data: []byte(`{"Shard":1,"Room":1,"warmup":"local-marker"}`)}}}
	if err := checkSplitWarmup(actual, spec, 1); err != nil {
		t.Fatal(err)
	}
	actual.Push.Channel = "foreign"
	if checkSplitWarmup(actual, spec, 1) == nil {
		t.Fatal("accepted foreign transport scope")
	}
	actual.Push.Channel = "room-b"
	actual.Push.Pub.Data = []byte(`{"Shard":1,"Room":1,"Seq":1,"warmup":"local-marker"}`)
	if checkSplitWarmup(actual, spec, 1) == nil {
		t.Fatal("accepted measured event as warmup")
	}
}

func TestSplitStageWatchdogChecksCancellationAtCutover(t *testing.T) {
	t.Run("armed but not started", func(t *testing.T) {
		stage, cancel := context.WithCancel(t.Context())
		fired := make(chan struct{})
		disarm := splitStageWatchdog(stage, func() { close(fired) })
		if !disarm() {
			t.Fatal("live stage could not disarm")
		}
		cancel()
		if disarm() {
			t.Fatal("canceled stage allowed measurement")
		}
		select {
		case <-fired:
			t.Fatal("successfully disarmed watchdog ran")
		default:
		}
	})
	t.Run("callback already started", func(t *testing.T) {
		stage, cancel := context.WithCancel(t.Context())
		defer cancel()
		started, released, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
		disarm := splitStageWatchdog(stage, func() { close(started); <-released; close(finished) })
		cancel()
		<-started
		close(released)
		if disarm() {
			t.Fatal("started watchdog allowed measurement")
		}
		select {
		case <-finished:
		default:
			t.Fatal("disarm failed to join started callback")
		}
	})
}
