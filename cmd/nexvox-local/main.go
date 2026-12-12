// Command nexvox-local runs the development host on literal loopback only.
// nexvox-local 命令仅在字面回环地址上运行开发主机。
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/lqepoch/nexvox/internal/platform/devhost"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := devhost.Run(ctx, os.Args[1:], os.Stdout, os.Stderr, os.LookupEnv)
	stop()
	if err != nil {
		os.Exit(1)
	}
}
