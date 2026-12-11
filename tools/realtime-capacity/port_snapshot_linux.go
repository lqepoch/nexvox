//go:build linux

package main

import (
	"bufio"
	"context"
	"io"
	"os"
	"strconv"
	"strings"
)

const (
	tcpSnapshotMaxRows  = 32768
	tcpSnapshotMaxBytes = 8 * 1024 * 1024
	tcpSnapshotMaxLine  = 512
)

func localPortBudget(ctx context.Context, low, high uint64, reserved string) (uint64, uint64, bool) {
	if ctx.Err() != nil {
		return 0, 0, false
	}
	ipv4, err := os.Open("/proc/self/net/tcp")
	if err != nil {
		return 0, 0, false
	}
	defer ipv4.Close()
	ipv6, err := os.Open("/proc/self/net/tcp6")
	if err != nil {
		return 0, 0, false
	}
	defer ipv6.Close()
	return portBudget(ctx, low, high, reserved, ipv4, ipv6)
}

func portBudget(ctx context.Context, low, high uint64, reserved string, ipv4, ipv6 io.Reader) (slots, bound uint64, known bool) {
	var seen [65536]bool
	slots, ok := reservedPortSlots(low, high, reserved, &seen)
	if !ok {
		return 0, 0, false
	}
	count4, ok := observeTCPPorts(ctx, ipv4, 8, low, high, &seen)
	if !ok {
		return slots, 0, false
	}
	count6, ok := observeTCPPorts(ctx, ipv6, 32, low, high, &seen)
	if !ok {
		return slots, 0, false
	}
	return slots, count4 + count6, true
}

func observeTCPPorts(ctx context.Context, src io.Reader, addressWidth int, low, high uint64, seen *[65536]bool) (uint64, bool) {
	// Ignore address/peer/UID data; keep and report only aggregate local port counts.
	// 不保存地址、对端或用户信息，仅统计本地端口总数。
	if src == nil || ctx.Err() != nil {
		return 0, false
	}
	limited := &io.LimitedReader{R: src, N: tcpSnapshotMaxBytes + 1}
	scan := bufio.NewScanner(limited)
	scan.Buffer(make([]byte, tcpSnapshotMaxLine), tcpSnapshotMaxLine)
	if !scan.Scan() {
		return 0, false
	}
	header := strings.Fields(scan.Text())
	if len(header) < 4 || header[0] != "sl" || header[1] != "local_address" || header[3] != "st" {
		return 0, false
	}
	var distinct uint64
	rows := 0
	for scan.Scan() {
		rows++
		if rows > tcpSnapshotMaxRows || ctx.Err() != nil {
			return 0, false
		}
		fields := strings.Fields(scan.Text())
		if len(fields) < 4 {
			return 0, false
		}
		local, portText, ok := strings.Cut(fields[1], ":")
		if !ok || len(local) != addressWidth || len(portText) != 4 {
			return 0, false
		}
		port, err := strconv.ParseUint(portText, 16, 16)
		if err != nil {
			return 0, false
		}
		if port >= low && port <= high && !seen[port] {
			seen[port] = true
			distinct++
		}
	}
	return distinct, scan.Err() == nil && limited.N > 0 && ctx.Err() == nil
}
