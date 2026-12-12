package devhost

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/lqepoch/nexvox/internal/observability/logging"
)

const (
	logLevelEnv             = "NEXVOX_LOG_LEVEL"
	localDiagnosticCapacity = 8
	localDiagnosticDrain    = 150 * time.Millisecond
)

var errDiagnostics = errors.New("local diagnostics unavailable")

// Run owns the one process logger and queue. Diagnostics are never the
// machine-readable stdout handshake or a substitute for a controlled CLI error.
// Run 持有进程唯一的日志器与队列；诊断不属于机器可读的标准输出，也不替代受控命令错误。
func Run(ctx context.Context, args []string, stdout, stderr io.Writer, lookup func(string) (string, bool)) error {
	level := logging.DefaultLevel
	if raw, present := lookup(logLevelEnv); present {
		parsed, err := logging.ParseLevel(raw)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, logging.ErrLevel)
			return logging.ErrLevel
		}
		level = parsed
	}
	logger, err := logging.New(logging.Config{Level: level}, stderr)
	if err != nil {
		if stderr != nil {
			_, _ = fmt.Fprintln(stderr, errDiagnostics)
		}
		return errDiagnostics
	}
	diagnostics, err := logging.NewPump(logger, localDiagnosticCapacity)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, errDiagnostics)
		return errDiagnostics
	}
	defer func() {
		// The host has already drained. Never wait indefinitely for an
		// arbitrary diagnostic writer, and never change the command result.
		// 此时主机已排空；不无限等待任意诊断写入器，也不改变命令执行结果。
		drain, cancel := context.WithTimeout(context.WithoutCancel(ctx), localDiagnosticDrain)
		defer cancel()
		_ = diagnostics.Shutdown(drain)
	}()
	err = run(ctx, args, stdout, diagnostics, (&net.ListenConfig{}).Listen)
	switch {
	case err == nil:
	case errors.Is(err, errUsage):
		_, _ = fmt.Fprintln(stderr, errUsage)
	case errors.Is(err, errBind):
		_, _ = fmt.Fprintln(stderr, errBind)
	case errors.Is(err, errFixture):
		_, _ = fmt.Fprintln(stderr, errFixture)
	case errors.Is(err, errLocalTLS):
		_, _ = fmt.Fprintln(stderr, errLocalTLS)
	case logger.Level() == logging.Off:
		_, _ = fmt.Fprintln(stderr, errRuntime)
	default:
		diagnostics.TryLog(logging.Event{Module: logging.Platform, Code: logging.DependencyUnavailable, Reason: logging.DependencyFailed})
	}
	return err
}
