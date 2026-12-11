// Command capacity-envelope estimates outbound application-payload fanout.
// 命令 capacity-envelope 估算应用层负载的出站扇出。
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"math/bits"
	"os"
)

type estimate struct {
	copiesPerSecond      uint64
	payloadBitsPerSecond uint64
}

// calculate assumes each original goes to every recipient. The result excludes
// transport overhead, control frames, and retransmissions.
// calculate 假定每条原始消息都发给所有接收者。结果不含传输开销、控制帧和重传。
func calculate(recipients, originalsPerSecond, payloadBytes uint64) (estimate, error) {
	hi, copies := bits.Mul64(recipients, originalsPerSecond)
	if hi != 0 {
		return estimate{}, errors.New("copies per second overflows uint64")
	}
	hi, bytesPerSecond := bits.Mul64(copies, payloadBytes)
	if hi != 0 || bytesPerSecond > ^uint64(0)/8 {
		return estimate{}, errors.New("payload bits per second overflows uint64")
	}
	return estimate{copiesPerSecond: copies, payloadBitsPerSecond: bytesPerSecond * 8}, nil
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("capacity-envelope", flag.ContinueOnError)
	flags.SetOutput(stderr)
	recipients := flags.Uint64("recipients", 30_000, "recipients per original")
	originals := flags.Uint64("originals-per-second", 30, "original publications per second")
	payload := flags.Uint64("payload-bytes", 256, "application payload bytes per publication")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return 0
	} else if err != nil {
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, "unexpected positional arguments")
		return 2
	}
	result, err := calculate(*recipients, *originals, *payload)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if _, err := fmt.Fprintf(stdout, "copies_per_second=%d\npayload_bits_per_second=%d\n", result.copiesPerSecond, result.payloadBitsPerSecond); err != nil {
		fmt.Fprintf(stderr, "write estimate: %v\n", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}
