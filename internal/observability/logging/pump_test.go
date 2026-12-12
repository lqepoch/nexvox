package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

func makePump(t *testing.T, level Level, sink io.Writer, capacity int) (*Logger, *Pump) {
	t.Helper()
	l, err := New(Config{Level: level}, sink)
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewPump(l, capacity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := p.Shutdown(ctx); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})
	return l, p
}

func readFrames(t *testing.T, sink *bytes.Buffer) []record {
	t.Helper()
	if sink.Len() == 0 {
		return nil
	}
	if sink.Bytes()[sink.Len()-1] != '\n' {
		t.Fatal("missing newline delimiter")
	}
	var found []record
	for _, line := range bytes.Split(bytes.TrimSuffix(sink.Bytes(), []byte("\n")), []byte("\n")) {
		var v record
		if err := json.Unmarshal(line, &v); err != nil || len(line)+1 > MaxRecordBytes || v.Time.Location() != time.UTC {
			t.Fatalf("invalid record: %v", err)
		}
		for _, b := range line {
			if b >= 128 {
				t.Fatal("returned non-ASCII data")
			}
		}
		found = append(found, v)
	}
	return found
}

func TestPumpShutdownDrainsFIFO(t *testing.T) {
	var sink bytes.Buffer
	_, p := makePump(t, Full, &sink, 4)
	p.TryLog(Event{Platform, ModuleStarted, NoReason})
	p.TryLog(Event{Identity, WorkCompleted, NoReason})
	p.TryLog(Event{Broker, DependencyUnavailable, DependencyFailed})
	p.TryLog(Event{Operations, ModuleStopped, NoReason})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	frames := readFrames(t, &sink)
	if len(frames) != 4 ||
		frames[0].Component != "platform" || frames[0].Event != "module_started" ||
		frames[1].Component != "identity" || frames[1].Event != "work_completed" ||
		frames[2].Component != "broker" || frames[2].Event != "dependency_unavailable" ||
		frames[2].Severity != "error" || frames[2].Reason != "dependency_failed" ||
		frames[3].Component != "operations" || frames[3].Event != "module_stopped" {
		t.Fatalf("wrong FIFO metadata: %#v", frames)
	}
	p.TryLog(Event{Channel, ModuleStarted, NoReason})
	if got := p.Stats(); got != (PumpStats{Closed: 1}) {
		t.Fatalf("unexpected drops: %#v", got)
	}
}

func holdFirstWrite(t *testing.T) (io.Writer, *bytes.Buffer, <-chan struct{}, func()) {
	t.Helper()
	started := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var b bytes.Buffer
	first := true
	writer := writerFunc(func(p []byte) (int, error) {
		if first {
			first = false
			close(started)
			<-release
		}
		return b.Write(p)
	})
	return writer, &b, started, unblock
}

func waitStart(t *testing.T, started <-chan struct{}) {
	t.Helper()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("sink writer never started")
	}
}

func TestPumpSwitchFiltersBeforeOfferAndAfterQueue(t *testing.T) {
	writer, sink, started, release := holdFirstWrite(t)
	l, p := makePump(t, Low, writer, 3)
	t.Cleanup(release)
	p.TryLog(Event{API, WorkCompleted, NoReason})
	p.TryLog(Event{API, ModuleStarted, NoReason})
	waitStart(t, started)
	if err := l.SetLevel(Full); err != nil {
		t.Fatal(err)
	}
	p.TryLog(Event{Realtime, StepObserved, NoReason})
	p.TryLog(Event{Storage, ModuleStarted, NoReason})
	if err := l.SetLevel(Off); err != nil {
		t.Fatal(err)
	}
	p.TryLog(Event{Channel, ModuleStarted, NoReason})
	release()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	frames := readFrames(t, sink)
	if len(frames) != 1 || frames[0].Component != "api" {
		t.Fatalf("only in-flight write may finish under Off: %#v", frames)
	}
	if got := p.Stats(); got != (PumpStats{Filtered: 4}) {
		t.Fatalf("expected exact offer and worker filtering: %#v", got)
	}
}

func TestPumpBlockedSinkTimeoutAndOverflow(t *testing.T) {
	writer, sink, started, release := holdFirstWrite(t)
	_, p := makePump(t, Full, writer, 1)
	t.Cleanup(release)
	event := Event{API, ModuleStarted, NoReason}
	p.TryLog(event)
	waitStart(t, started)
	offers := make(chan struct{})
	go func() {
		p.TryLog(event)
		p.TryLog(event)
		close(offers)
	}()
	select {
	case <-offers:
	case <-time.After(time.Second):
		t.Fatal("offers blocked on held writer")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- p.Shutdown(ctx) }()
	select {
	case err := <-result:
		if err != context.DeadlineExceeded {
			t.Fatalf("shutdown error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown blocked on arbitrary writer")
	}
	p.TryLog(event)
	release()
	wait, cancelWait := context.WithTimeout(t.Context(), time.Second)
	defer cancelWait()
	if err := p.Shutdown(wait); err != nil {
		t.Fatal(err)
	}
	if got := p.Stats(); got != (PumpStats{Overflow: 1, Closed: 1, ShutdownDrops: 1}) || len(readFrames(t, sink)) != 1 {
		t.Fatalf("wrong abandoned output/counters: %#v", got)
	}
}

func TestPumpProducerShutdownAccounting(t *testing.T) {
	var sink bytes.Buffer
	_, p := makePump(t, Full, &sink, 32)
	const workers, each = 16, 100
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			<-start
			for range each {
				p.TryLog(Event{Identity, ModuleStarted, NoReason})
			}
		})
	}
	close(start)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	stats := p.Stats()
	emitted := len(readFrames(t, &sink))
	if uint64(emitted)+stats.Closed+stats.Overflow != workers*each ||
		stats.Filtered+stats.ShutdownDrops+stats.Invalid+stats.SinkFailures != 0 {
		t.Fatalf("unaccounted events: emitted=%d, %#v", emitted, stats)
	}
}

func TestPumpSinkFailuresAreCountedWithoutRetry(t *testing.T) {
	total := 0
	_, p := makePump(t, Full, writerFunc(func(line []byte) (int, error) {
		total++
		if strings.Contains(string(line), "raw error") {
			t.Error("raw sink error fed back into output")
		}
		return 0, errors.New("raw error")
	}), 2)
	p.TryLog(Event{Storage, DependencyUnavailable, DependencyFailed})
	p.TryLog(Event{Storage, ModuleStarted, NoReason})
	p.TryLog(Event{Storage, 255, NoReason})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if got := p.Stats(); total != 2 || got != (PumpStats{SinkFailures: 2, Invalid: 1}) {
		t.Fatalf("wrong sink failure counts or retried: n=%d, %#v", total, got)
	}
}
