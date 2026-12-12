// Command nexvox starts only an explicitly selected, integrated runtime mode.
// nexvox 命令仅启动显式选择且已完成集成的运行模式。
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/lqepoch/nexvox/internal/platform/devhost"
	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	status := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	if status != 0 {
		os.Exit(status)
	}
}

func run(ctx context.Context, args []string, out, errOut io.Writer) int {
	if len(args) > 0 && args[0] == "verify-deployment" {
		return verifyDeployment(ctx, args[1:], out, errOut, preflight.VerifyDeploymentArtifact)
	}
	if len(args) < 2 || args[0] != "--mode" {
		_, _ = fmt.Fprintln(errOut, "use --mode local --fixture <owner-only JSON file> [--bind <literal loopback>]")
		return 2
	}
	if args[1] != "local" {
		// Reject unsupported modes before acquiring any listener, credentials or fixture.
		// 获取监听器、凭证或测试数据前即拒绝尚未集成的模式。
		_, _ = fmt.Fprintln(errOut, "runtime mode unavailable; currently supported: local")
		return 2
	}
	if err := devhost.Run(ctx, args[2:], out, errOut, os.LookupEnv); err != nil {
		return 1
	}
	return 0
}

func verifyDeployment(ctx context.Context, args []string, out, errOut io.Writer, verify func(context.Context, string, string, string) error) int {
	if len(args) != 3 {
		_, _ = fmt.Fprintln(errOut, "use verify-deployment <candidate-file> <approval-manifest> <detached-signature>")
		return 2
	}
	if err := verify(ctx, args[0], args[1], args[2]); err != nil {
		_, _ = fmt.Fprintln(errOut, "deployment artifact verification failed")
		return 1
	}
	if _, err := fmt.Fprintln(out, "matches trusted signed approval bytes; production not started"); err != nil {
		return 1
	}
	return 0
}
