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
		return errors.New("usage: go run ./tools/local-test dynamodb (--archive PATH | --emulator-dir PATH) [--valkey-archive PATH] [--world-wss32], or local-test rest-interop, or local-test browser-node --go PATH --node PATH --tsc PATH")
	}
	flags := flag.NewFlagSet("local-test dynamodb", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	archive := flags.String("archive", "", "")
	valkey := flags.String("valkey-archive", "", "")
	emulator := flags.String("emulator-dir", "", "")
	wss32 := flags.Bool("world-wss32", false, "")
	if flags.Parse(args[1:]) != nil || flags.NArg() != 0 {
		return errors.New("invalid local DynamoDB test arguments")
	}
	var emulatorSet, archiveSet, valkeySet bool
	flags.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "emulator-dir":
			emulatorSet = true
		case "archive":
			archiveSet = true
		case "valkey-archive":
			valkeySet = true
		}
	})
	if emulatorSet && (*emulator == "" || archiveSet || (valkeySet && *valkey == "")) {
		return errors.New("choose one DynamoDB source and pass an explicit Valkey archive path when selected")
	}
	if *wss32 && (*emulator == "" || !valkeySet || *valkey == "") {
		return errors.New("the fixed 32-socket calibration requires an explicit signed emulator and Valkey archive")
	}
	if *emulator == "" {
		if !archiveSet {
			*archive = os.Getenv("NEXVOX_DYNAMO_LOCAL_ARCHIVE")
		}
		if !valkeySet {
			*valkey = os.Getenv("NEXVOX_DYNAMO_VALKEY_ARCHIVE")
		}
		if *archive == "" {
			return errors.New("provide the pinned DynamoDB Local archive with --archive or use --emulator-dir")
		}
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
	if *emulator != "" {
		return runAWSEmulator(ctx, root, *emulator, *valkey, *wss32, stdout)
	}
	return runDynamo(ctx, root, *archive, *valkey, stdout)
}
