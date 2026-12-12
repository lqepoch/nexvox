// Command local-test runs owned provider integration suites without a shell.
// local-test 命令不通过 shell 运行自有提供方集成测试。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout io.Writer) error {
	if len(args) == 1 && args[0] == "rest-interop" {
		return restInterop(ctx, stdout)
	}
	if len(args) > 0 && args[0] == "browser-node" {
		return browserNode(ctx, args[1:], stdout)
	}
	if len(args) == 0 || args[0] != "dynamodb" {
		return errors.New("usage: go run ./tools/local-test dynamodb --archive PATH [--valkey-archive PATH], or local-test rest-interop, or local-test browser-node --go PATH --node PATH --tsc PATH")
	}
	flags := flag.NewFlagSet("local-test dynamodb", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	archive := flags.String("archive", os.Getenv("NEXVOX_DYNAMO_LOCAL_ARCHIVE"), "")
	valkey := flags.String("valkey-archive", os.Getenv("NEXVOX_DYNAMO_VALKEY_ARCHIVE"), "")
	if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *archive == "" {
		return errors.New("provide the pinned DynamoDB Local archive with --archive")
	}
	root, err := os.Getwd()
	if err != nil {
		return errors.New("cannot resolve repository root")
	}
	if _, err := os.Stat(filepath.Join(root, "tests", "integration", "dynamo", "Loopback.java")); err != nil {
		return errors.New("run local-test from the repository root")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	return runDynamo(ctx, root, *archive, *valkey, stdout)
}
