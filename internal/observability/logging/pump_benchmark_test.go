package logging

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"
)

type benchmarkBlockedWriter struct {
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (w *benchmarkBlockedWriter) Write(data []byte) (int, error) {
	w.once.Do(func() { close(w.entered) })
	<-w.release
	return len(data), nil
}

// BenchmarkPumpOffer contrasts producer-side filtering and dropping; it does
// not measure event encoding, output throughput, or accepted-event latency.
// BenchmarkPumpOffer 对照生产者侧的过滤与丢弃成本，不测量编码、输出吞吐或成功入队延迟。
func BenchmarkPumpOffer(b *testing.B) {
	const capacity = 8
	event := Event{Module: Operations, Code: StepObserved}
	for _, spec := range []struct {
		name   string
		config Config
		block  bool
	}{
		{name: "DefaultLowFiltered"},
		{name: "FullBlockedSaturated", config: Config{Level: Full}, block: true},
	} {
		b.Run(spec.name, func(b *testing.B) {
			b.StopTimer()
			var sink io.Writer = io.Discard
			var blocked *benchmarkBlockedWriter
			if spec.block {
				blocked = &benchmarkBlockedWriter{entered: make(chan struct{}), release: make(chan struct{})}
				sink = blocked
			}
			logger, err := New(spec.config, sink)
			if err != nil {
				b.Fatal(err)
			}
			pump, err := NewPump(logger, capacity)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() {
				if blocked != nil {
					close(blocked.release)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				if err := pump.Shutdown(ctx); err != nil {
					b.Fatal(err)
				}
			})
			if blocked != nil {
				pump.TryLog(event)
				select {
				case <-blocked.entered:
				case <-time.After(2 * time.Second):
					b.Fatal("bench writer never began")
				}
				for range capacity {
					pump.TryLog(event)
				}
				if len(pump.queue) != capacity {
					b.Fatal("queue is not stably saturated")
				}
			} else if logger.Level() != Low {
				b.Fatal("expected the unconfigured default")
			}
			before := pump.Stats()
			b.ReportAllocs()
			b.ResetTimer()
			b.StartTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					pump.TryLog(event)
				}
			})
			b.StopTimer()
			after := pump.Stats()
			got := after.Filtered - before.Filtered
			if spec.block {
				got = after.Overflow - before.Overflow
			}
			if got != uint64(b.N) || after.Invalid != before.Invalid || after.Closed != before.Closed || after.SinkFailures != before.SinkFailures {
				b.Fatalf("unexpected offer classifications (%d/%d), before=%+v after=%+v", got, b.N, before, after)
			}
		})
	}
}
