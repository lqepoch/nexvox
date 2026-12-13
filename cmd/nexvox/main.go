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
	"github.com/lqepoch/nexvox/internal/platform/emulatorhost"
	"github.com/lqepoch/nexvox/internal/platform/gatewayhost"
	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	if len(os.Args) > 2 && os.Args[1] == "--mode" && os.Args[2] == "protected-emulator" {
		defer context.AfterFunc(ctx, func() { _ = os.Stdin.Close() })()
	}
	status := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	if status != 0 {
		os.Exit(status)
	}
}

func run(ctx context.Context, args []string, out, errOut io.Writer) int {
	return runInput(ctx, args, os.Stdin, out, errOut)
}

func runInput(ctx context.Context, args []string, input io.Reader, out, errOut io.Writer) int {
	if len(args) > 0 && args[0] == "verify-deployment" {
		return verifyDeployment(ctx, args[1:], out, errOut, preflight.VerifyDeploymentArtifact)
	}
	if len(args) < 2 || args[0] != "--mode" {
		_, _ = fmt.Fprintln(errOut, "use --mode local --fixture <owner-only JSON file> [--bind <literal loopback>]")
		return 2
	}
	if args[1] == "protected-emulator" {
		if len(args) != 3 || args[2] != "--stdin-config" {
			_, _ = fmt.Fprintln(errOut, "use --mode protected-emulator --stdin-config")
			return 2
		}
		if err := emulatorhost.Run(ctx, input, out); err != nil {
			_, _ = fmt.Fprintln(errOut, "protected emulator startup or runtime failed")
			return 1
		}
		return 0
	}
	if args[1] == "receiver-gateway" {
		if len(args) != 8 {
			_, _ = fmt.Fprintln(errOut, "use --mode receiver-gateway <candidate-file> <approval-manifest> <detached-signature> <certificate> <private-key> <edge-client-ca>")
			return 2
		}
		if err := gatewayhost.Run(ctx, args[2], args[3], args[4], args[5], args[6], args[7]); err != nil {
			_, _ = fmt.Fprintln(errOut, "approved receiver gateway unavailable")
			return 1
		}
		return 0
	}
	if args[1] != "local" {
		// Reject unsupported modes before acquiring any listener, credentials or fixture.
		// 获取监听器、凭证或测试数据前即拒绝尚未集成的模式。
		_, _ = fmt.Fprintln(errOut, "runtime mode unavailable; currently supported: local, protected-emulator, receiver-gateway")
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
