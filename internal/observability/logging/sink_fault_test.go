package logging

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"
)

func TestPanicInDiagnosticSinkDoesNotLeakOrPoisonEmit(t *testing.T) {
	const privateSentinel = "synthetic private writer detail"
	for _, mode := range []string{"sentinel", "nil"} {
		t.Run(mode, func(t *testing.T) {
			var sink bytes.Buffer
			calls := 0
			logger, err := New(Config{Level: Off}, writerFunc(func(p []byte) (int, error) {
				calls++
				if calls == 1 {
					if mode == "nil" {
						panic(nil)
					}
					panic(privateSentinel)
				}
				return sink.Write(p)
			}))
			if err != nil {
				t.Fatal(err)
			}
			first := Event{Platform, ModuleStarted, NoReason}
			if err := logger.Emit(first); err != nil || calls != 0 {
				t.Fatalf("Off performed a sink call: %v, %d", err, calls)
			}
			if err := logger.SetLevel(Low); err != nil {
				t.Fatal(err)
			}
			if err := logger.Emit(first); err != ErrSink || calls != 1 || sink.Len() != 0 {
				t.Fatalf("panicking writer was not one safe failed call: %v, %d", err, calls)
			}
			if err := logger.Emit(Event{Platform, ModuleStopped, NoReason}); err != nil || calls != 2 {
				t.Fatalf("subsequent emit did not proceed: %v, %d", err, calls)
			}
			frames := readFrames(t, &sink)
			if len(frames) != 1 || frames[0].Event != "module_stopped" || strings.Contains(sink.String(), privateSentinel) {
				t.Fatalf("wrong emitted record after failed sink call")
			}
		})
	}
}

func TestPumpCountsOneSinkPanicAndDrainsNextRecord(t *testing.T) {
	const privateSentinel = "synthetic private panic detail"
	var sink bytes.Buffer
	calls := 0
	_, p := makePump(t, Low, writerFunc(func(line []byte) (int, error) {
		calls++
		if calls == 1 {
			panic(privateSentinel)
		}
		return sink.Write(line)
	}), 2)
	p.TryLog(Event{Platform, ModuleStarted, NoReason})
	p.TryLog(Event{Platform, ModuleStopped, NoReason})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if got := p.Stats(); got != (PumpStats{SinkFailures: 1}) {
		t.Fatalf("wrong sink accounting: %+v", got)
	}
	frames := readFrames(t, &sink)
	if calls != 2 || len(frames) != 1 || frames[0].Event != "module_stopped" || strings.Contains(sink.String(), privateSentinel) {
		t.Fatalf("worker retried or could not continue after panic, calls: %d", calls)
	}
}
