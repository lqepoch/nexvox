package logging

import (
	"encoding/json"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// MaxRecordBytes caps one JSON line including the trailing newline.
// MaxRecordBytes 限制单行 JSON 的大小，包括末尾换行符。
const MaxRecordBytes = 256

var (
	// ErrSink indicates a missing or failed sink, without raw sink details.
	// ErrSink 表示输出目标缺失或失败，不包含目标的原始错误详情。
	ErrSink = errors.New("diagnostic log sink unavailable")
	// ErrEvent indicates invalid or unencodable structured diagnostic data.
	// ErrEvent 表示结构化诊断数据无效或无法编码。
	ErrEvent = errors.New("invalid diagnostic log event")
)

// Config selects verbosity; a zero Level uses DefaultLevel.
// Config 选择详细级别；零值 Level 使用 DefaultLevel。
type Config struct {
	Level Level
}

// Logger serializes writes to its trusted caller-owned sink. It must not be copied.
// Logger 串行写入由调用方持有的可信输出目标，不得被复制。
// A synchronous sink can block. Use Emit only from a sink worker, not a business request.
// 同步输出目标可能阻塞；仅从输出工作协程调用 Emit，不要在业务请求中调用。
// Diagnostics are best effort: callers must not change business results due to an emit failure.
// 诊断尽力输出：调用方不得因诊断失败而改变业务结果。
type Logger struct {
	level atomic.Uint32
	sink  io.Writer
	mu    sync.Mutex
}

// New constructs the shared logger. It requires a sink even when initially Off.
// New 构造共享日志器；即使初始级别为 Off，也要求配置输出目标。
func New(cfg Config, sink io.Writer) (*Logger, error) {
	level := cfg.Level
	if level == 0 {
		level = DefaultLevel
	}
	if level.String() == "" {
		return nil, ErrLevel
	}
	if sink == nil {
		return nil, ErrSink
	}
	l := &Logger{sink: sink}
	l.level.Store(uint32(level))
	return l, nil
}

// SetLevel changes verbosity for every component using this logger. Already
// admitted writes can finish; calls starting after the switch observe the new value.
// SetLevel 为所有使用该日志器的组件更改详细级别。已准入写入可完成；
// 切换后启动的调用使用新值。
func (l *Logger) SetLevel(level Level) error {
	if level.String() == "" {
		return ErrLevel
	}
	if l == nil || l.sink == nil {
		return ErrSink
	}
	l.level.Store(uint32(level))
	return nil
}

// Level returns the current verbosity; an uninitialized logger reports the default.
// Level 返回当前详细级别；未初始化的日志器报告默认级别。
func (l *Logger) Level() Level {
	if l == nil {
		return DefaultLevel
	}
	if level := Level(l.level.Load()); level != 0 {
		return level
	}
	return DefaultLevel
}

type record struct {
	Time      time.Time `json:"time"`
	Component string    `json:"component"`
	Severity  string    `json:"severity"`
	Event     string    `json:"event"`
	Reason    string    `json:"reason,omitempty"`
}

// Emit ignores disabled events before serialization and never retries sink writes.
// Emit 在序列化前跳过已禁用事件，绝不重试输出写入。
// A failed, short or panicking write may have left a partial record in the sink.
// 写入失败、截断或触发 panic 时，输出目标可能保留不完整记录。
func (l *Logger) Emit(event Event) error {
	_, err := l.emit(event)
	return err
}

func (l *Logger) emit(event Event) (filtered bool, err error) {
	if l == nil || l.sink == nil {
		return false, ErrSink
	}
	level := l.Level()
	if level == Off {
		return true, nil
	}
	code, minimum, severity := event.Code.descriptor()
	if minimum == 0 {
		return false, ErrEvent
	}
	if minimum > level {
		return true, nil
	}
	module := event.Module.label()
	reason, known := event.Reason.label()
	if module == "" || !known {
		return false, ErrEvent
	}
	out, err := json.Marshal(record{Time: time.Now().UTC(), Component: module, Severity: severity, Event: code, Reason: reason})
	if err != nil || len(out) >= MaxRecordBytes {
		return false, ErrEvent
	}
	out = append(out, '\n')
	l.mu.Lock()
	defer l.mu.Unlock()
	return false, writeSink(l.sink, out)
}

// writeSink contains only panics from the caller-owned writer; it cannot undo
// partial writes, cancel blocked I/O, or turn runtime.Goexit into a return.
// writeSink 仅隔离调用方写入目标的 panic，不能撤销部分写入、取消阻塞 I/O
// 或把 runtime.Goexit 转换成正常返回。
func writeSink(sink io.Writer, line []byte) (result error) {
	returned := false
	defer func() {
		// Track return rather than testing the recovered value (including panic(nil)).
		// 判断 Write 是否返回，而不依赖被捕获的值（包括 panic(nil)）。
		if !returned {
			_ = recover()
			result = ErrSink
		}
	}()
	n, err := sink.Write(line)
	returned = true
	if err != nil || n != len(line) {
		return ErrSink
	}
	return nil
}
