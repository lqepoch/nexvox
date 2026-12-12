package logging

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"testing"
	"time"
)

func TestVerbosityLabels(t *testing.T) {
	for _, tt := range []struct {
		raw, canonical string
		level          Level
	}{
		{"oFf", "Off", Off}, {"low", "Low", Low}, {"Medium", "Medium", Medium},
		{"HIGH", "High", High}, {"Full", "Full", Full},
	} {
		got, err := ParseLevel(tt.raw)
		if err != nil || got != tt.level || got.String() != tt.canonical {
			t.Errorf("ParseLevel(%q) = (%v, %v), want %s", tt.raw, got, err, tt.canonical)
		}
	}
	for _, raw := range []string{"", " Low", "Full\n", "debug", "fatal", "K", "Ｏff", "1"} {
		if got, err := ParseLevel(raw); got != 0 || err != ErrLevel {
			t.Errorf("invalid label returned a level or unsanitized error")
		}
	}
}

func TestOneSwitchControlsAllComponents(t *testing.T) {
	var sink bytes.Buffer
	log, err := New(Config{}, &sink)
	if err != nil || log.Level() != Low {
		t.Fatalf("default must be Low: %v", err)
	}
	codes := []Code{ModuleStarted, ModuleStopped, DependencyUnavailable, RequestRejected, WorkCompleted, RetryScheduled, StateTransition, PolicyEvaluated, StepObserved}
	for i, level := range []Level{Off, Full, Low, Medium, High} {
		if err := log.SetLevel(level); err != nil {
			t.Fatal(err)
		}
		if err := log.SetLevel(0); err != ErrLevel || log.Level() != level {
			t.Fatal("invalid level replaced prior configuration")
		}
		for m := Platform; m <= Operations; m++ {
			for _, c := range codes {
				if err := log.Emit(Event{m, c, NoReason}); err != nil {
					t.Fatal(err)
				}
			}
		}
		if got, want := bytes.Count(sink.Bytes(), []byte("\n")), int(Operations)*[]int{0, 9, 3, 5, 8}[i]; got != want {
			t.Fatalf("%s wrote %d records, want %d", level, got, want)
		}
		sink.Reset()
	}
	explicit, err := New(Config{Level: Off}, &sink)
	if err != nil || explicit.Level() != Off || explicit.Emit(Event{}) != nil || sink.Len() != 0 {
		t.Fatal("explicit Off was not silent")
	}
}

func TestStructuredOutputAndFailure(t *testing.T) {
	var sink bytes.Buffer
	log, err := New(Config{}, &sink)
	if err != nil {
		t.Fatal(err)
	}
	// A known filtered code never validates its optional fields or writes.
	// 已知但被过滤的事件不会验证可选字段，也不会写入。
	if err := log.Emit(Event{255, StepObserved, 255}); err != nil || sink.Len() != 0 {
		t.Fatal("filtered event reached validation or sink")
	}
	for _, event := range []Event{{255, ModuleStarted, NoReason}, {API, 255, NoReason}, {API, ModuleStarted, 255}} {
		if err := log.Emit(event); err != ErrEvent || sink.Len() != 0 {
			t.Fatal("unregistered event or field reached sink")
		}
	}
	if err := log.Emit(Event{Broker, DependencyUnavailable, DependencyFailed}); err != nil {
		t.Fatal(err)
	}
	if sink.Len() > MaxRecordBytes || sink.Bytes()[sink.Len()-1] != '\n' {
		t.Fatal("sink record exceeded bound or was not newline framed")
	}
	var body map[string]string
	if err := json.Unmarshal(sink.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	at, err := time.Parse(time.RFC3339Nano, body["time"])
	if err != nil || at.Location() != time.UTC || len(body) != 5 ||
		body["component"] != "broker" || body["event"] != "dependency_unavailable" ||
		body["severity"] != "error" || body["reason"] != "dependency_failed" {
		t.Fatalf("unexpected structured output: %v, %v", body, err)
	}
	calls := 0
	lost := errors.New("untrusted writer error text")
	for _, result := range []struct {
		size int
		err  error
	}{{0, lost}, {1, nil}} {
		l, err := New(Config{}, writerFunc(func([]byte) (int, error) {
			calls++
			return result.size, result.err
		}))
		if err != nil || l.Emit(Event{Operations, ModuleStarted, NoReason}) != ErrSink {
			t.Fatal("sink failure was not scrubbed")
		}
	}
	if calls != 2 {
		t.Fatal("sink retried writes")
	}
	if _, err := New(Config{}, nil); err != ErrSink {
		t.Fatal("missing sink accepted")
	}
	if _, err := New(Config{Level: 255}, io.Discard); err != ErrLevel {
		t.Fatal("invalid config accepted")
	}
}

type writerFunc func([]byte) (int, error)

func (w writerFunc) Write(p []byte) (int, error) { return w(p) }

func TestConcurrentEmitAndSharedSwitch(t *testing.T) {
	var sink bytes.Buffer
	l, err := New(Config{Level: Full}, &sink)
	if err != nil {
		t.Fatal(err)
	}
	var workers sync.WaitGroup
	run := func(f func()) {
		workers.Go(f)
	}
	for m := Platform; m <= Operations; m++ {
		run(func() {
			for range 100 {
				if err := l.Emit(Event{m, ModuleStarted, NoReason}); err != nil {
					t.Errorf("emit: %v", err)
				}
			}
		})
	}
	run(func() {
		for i := range 100 {
			if err := l.SetLevel([]Level{Off, Full, Low}[i%3]); err != nil {
				t.Errorf("switch: %v", err)
			}
		}
	})
	workers.Wait()
	prior := bytes.Count(sink.Bytes(), []byte("\n"))
	if err := l.SetLevel(Full); err != nil {
		t.Fatal(err)
	}
	for m := Platform; m <= Operations; m++ {
		if err := l.Emit(Event{m, StepObserved, NoReason}); err != nil {
			t.Fatal(err)
		}
	}
	lines := bytes.Split(bytes.TrimSuffix(sink.Bytes(), []byte("\n")), []byte("\n"))
	if len(lines) != prior+int(Operations) {
		t.Fatal("shared switch did not apply to all components")
	}
	for _, line := range lines {
		if len(line)+1 > MaxRecordBytes || !json.Valid(line) {
			t.Fatal("concurrent write was interleaved or exceeded bound")
		}
	}
}
