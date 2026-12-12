//go:build linux

// Command realtime-capacity reports local readiness estimates without starting any load.
// Command realtime-capacity 报告本地就绪估算，不启动负载。
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const mib = 1024 * 1024
const maxRead = 64 * 1024

type plan struct{ Peers, Workers, PerPeerKiB, PerWorkerMiB, CoordinatorMiB, PortsReserved, RequiredCPUMilli uint64 }

type budget struct {
	PortRangeAfterReservations, TCPBoundEphemeralPorts uint64
	CgroupV2                                           cgroupV2Diagnostics

	FDSoft, FDSystemFree, MemoryHost, MemoryCgroup, CPUMilli, Ports, PIDFree                            uint64
	FDSoftKnown, FDSystemKnown, MemoryHostKnown, MemoryCgroupKnown, CPUQuotaKnown, PortsKnown, PIDKnown bool
}
type report struct {
	Plan                                                                     plan
	Resources                                                                budget
	CoordinatorFD, MaxWorkerFD, AggregateFD, MemoryBytes, SocketPorts, Tasks uint64
	Reasons                                                                  []string
	Status                                                                   string
}

func calculate(p plan, b budget) report {
	r := report{Plan: p, Resources: b, Status: "blocked", Reasons: []string{}}
	if p.Peers < 1 || p.Peers > 10000 || p.Workers < 1 || p.Workers > 32 || p.Workers > p.Peers ||
		p.PerPeerKiB < 1 || p.PerPeerKiB > 65536 || p.PerWorkerMiB < 1 || p.PerWorkerMiB > 32768 ||
		p.CoordinatorMiB < 1 || p.CoordinatorMiB > 32768 || p.PortsReserved < 1 || p.PortsReserved > 65535 ||
		p.RequiredCPUMilli < 1 || p.RequiredCPUMilli > 256000 {
		r.Reasons = append(r.Reasons, "invalid or uncalibrated plan bounds")
		return r
	}
	// One accepted fd per peer at the coordinator, one outbound fd per peer at its worker.
	// 每个连接在协调器占用一个已接收 FD，在对应工作进程占用一个出站 FD。
	r.CoordinatorFD = p.Peers + 64 + 4*p.Workers
	r.MaxWorkerFD = (p.Peers+p.Workers-1)/p.Workers + 32
	r.AggregateFD = r.CoordinatorFD + p.Peers + 32*p.Workers
	r.MemoryBytes = (p.CoordinatorMiB+p.PerWorkerMiB*p.Workers)*mib + p.Peers*p.PerPeerKiB*1024
	r.SocketPorts = p.Peers + p.PortsReserved
	r.Tasks = 32 + 16*p.Workers
	require := func(known, fits bool, name string) {
		if !known {
			r.Reasons = append(r.Reasons, name+": unavailable or ambiguous")
			return
		}
		if !fits {
			r.Reasons = append(r.Reasons, name+": insufficient headroom")
		}
	}
	require(b.FDSoftKnown, r.CoordinatorFD <= b.FDSoft && r.MaxWorkerFD <= b.FDSoft, "per-process soft FD limit")
	require(b.FDSystemKnown, r.AggregateFD <= b.FDSystemFree*3/4, "aggregate host FD headroom")
	require(b.MemoryHostKnown, r.MemoryBytes <= b.MemoryHost*3/4, "visible host memory")
	require(b.MemoryCgroupKnown, r.MemoryBytes <= b.MemoryCgroup*3/4, "cgroup memory")
	require(b.CPUQuotaKnown, p.RequiredCPUMilli <= b.CPUMilli*3/4, "runtime/cgroup CPU")
	require(b.PortsKnown, r.SocketPorts <= b.Ports*3/4, "visible TCP ephemeral port headroom")
	require(b.PIDKnown, r.Tasks <= b.PIDFree*3/4, "cgroup process/task headroom")
	if len(r.Reasons) == 0 {
		r.Status = "estimate-fits-not-authorized"
	}
	return r
}

func localBudget(ctx context.Context) budget {
	var b budget
	read := func(path string) []string { raw, _ := readRaw(ctx, path); return strings.Fields(raw) }
	var limit syscall.Rlimit
	if syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit) == nil && limit.Cur <= 1<<48 {
		b.FDSoft, b.FDSoftKnown = limit.Cur, true
	}
	if v := read("/proc/sys/fs/file-nr"); len(v) == 3 {
		allocated, a := number(v[0])
		ceiling, c := number(v[2])
		if a && c && allocated <= ceiling {
			b.FDSystemFree, b.FDSystemKnown = ceiling-allocated, true
		}
	}
	if v := read("/proc/meminfo"); len(v) > 0 {
		for i := 0; i+2 < len(v); i++ {
			if v[i] == "MemAvailable:" && v[i+2] == "kB" {
				if n, ok := number(v[i+1]); ok && n <= 1<<38 {
					b.MemoryHost, b.MemoryHostKnown = n*1024, true
				}
				break
			}
		}
	}
	if v := read("/proc/sys/net/ipv4/ip_local_port_range"); len(v) == 2 {
		low, l := number(v[0])
		high, h := number(v[1])
		if l && h && low > 0 && low <= high && high <= 65535 {
			raw, ok := readRaw(ctx, "/proc/sys/net/ipv4/ip_local_reserved_ports")
			if ok {
				b.PortRangeAfterReservations, b.TCPBoundEphemeralPorts, b.PortsKnown = localPortBudget(ctx, low, high, raw)
				if b.PortsKnown {
					b.Ports = b.PortRangeAfterReservations - b.TCPBoundEphemeralPorts
				}
			}
		}
	}
	b.CPUMilli = uint64(min(runtime.NumCPU(), runtime.GOMAXPROCS(0))) * 1000
	b.CgroupV2.Topology = "unavailable-or-unverified"
	if dir, ok := rootCgroup(ctx); ok {
		b.CgroupV2.Topology = "visible-mount-root-host-ancestry-unverified"
		readController := func(dir, file string) []string {
			path := filepath.Join(dir, file)
			raw, ok := readRaw(ctx, path)
			if !ok && ctx.Err() == nil {
				_, err := os.Stat(path)
				if errors.Is(err, os.ErrNotExist) {
					b.CgroupV2.noteAbsent(dir, file)
				}
			}
			return controllerFields(raw, ok)
		}
		// Walk only from the process's verified cgroup to its visible mount root.
		// 仅从已核验的进程控制组向上检查到可见的挂载根。
		b.MemoryCgroup, b.MemoryCgroupKnown = b.MemoryHost, b.MemoryHostKnown
		b.CPUQuotaKnown, b.PIDKnown = true, true
		b.PIDFree = 1 << 48
		for {
			cap, used := readController(dir, "memory.max"), readController(dir, "memory.current")
			room, ok := headroom(cap, used)
			if !ok {
				b.MemoryCgroupKnown = false
			} else {
				b.MemoryCgroup = min(b.MemoryCgroup, room)
			}
			cpu := readController(dir, "cpu.max")
			if len(cpu) != 2 {
				b.CPUQuotaKnown = false
			} else if period, p := number(cpu[1]); !p || period == 0 {
				b.CPUQuotaKnown = false
			} else if cpu[0] != "max" {
				if quota, q := number(cpu[0]); !q || quota > 1<<48 {
					b.CPUQuotaKnown = false
				} else {
					b.CPUMilli = min(b.CPUMilli, quota*1000/period)
				}
			}
			room, ok = headroom(readController(dir, "pids.max"), readController(dir, "pids.current"))
			if !ok {
				b.PIDKnown = false
			} else {
				b.PIDFree = min(b.PIDFree, room)
			}
			if dir == cgroupMount {
				break
			}
			dir = filepath.Dir(dir)
		}
	}
	return b
}

func readRaw(ctx context.Context, path string) (string, bool) {
	if ctx.Err() != nil {
		return "", false
	}
	f, err := os.Open(path)
	if err != nil {
		return "", false
	}
	defer f.Close()
	v, err := io.ReadAll(io.LimitReader(f, maxRead+1))
	return string(v), err == nil && len(v) <= maxRead && ctx.Err() == nil
}

func usablePorts(low, high uint64, raw string) (uint64, bool) {
	return reservedPortSlots(low, high, raw, nil)
}

func reservedPortSlots(low, high uint64, raw string, used *[65536]bool) (uint64, bool) {
	if low < 1 || high > 65535 || low > high {
		return 0, false
	}
	slots := high - low + 1
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return slots, true
	}
	var previous uint64
	for _, item := range strings.Split(raw, ",") {
		start, end, span := strings.Cut(item, "-")
		a, ok := number(start)
		if !ok || a < 1 || a > 65535 {
			return 0, false
		}
		z := a
		if span {
			z, ok = number(end)
			if !ok || z < a || z > 65535 {
				return 0, false
			}
		}
		// The kernel emits ascending, merged ranges. Reject overlaps/reordering before looping.
		// 内核输出升序且已合并的区间；循环前拒绝重叠或乱序。
		if a <= previous {
			return 0, false
		}
		previous = z
		if start, end := max(a, low), min(z, high); start <= end {
			slots -= end - start + 1
			if used != nil {
				for port := start; port <= end; port++ {
					used[port] = true
				}
			}
		}
	}
	return slots, true
}

func number(s string) (uint64, bool) {
	v, err := strconv.ParseUint(s, 10, 64)
	return v, err == nil && v <= 1<<56
}

func headroom(cap, used []string) (uint64, bool) {
	if len(cap) != 1 || len(used) != 1 {
		return 0, false
	}
	consumed, ok := number(used[0])
	if !ok {
		return 0, false
	}
	if cap[0] == "max" {
		return 1 << 56, true
	}
	n, ok := number(cap[0])
	if !ok {
		return 0, false
	}
	if consumed >= n {
		return 0, true
	}
	return n - consumed, true
}

func rootCgroup(ctx context.Context) (string, bool) {
	if ctx.Err() != nil {
		return "", false
	}
	// A mounted nested subtree can hide limiting ancestors; fail closed rather than estimating.
	// 挂载子树可能隐藏限制祖先；遇到不确定情况关闭，不进行估算。
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return "", false
	}
	defer f.Close()
	scan := bufio.NewScanner(io.LimitReader(f, maxRead+1))
	found := false
	for scan.Scan() {
		parts := strings.SplitN(scan.Text(), " - ", 2)
		if len(parts) != 2 {
			continue
		}
		fields := strings.Fields(parts[0])
		if len(fields) > 4 && fields[3] == "/" && fields[4] == cgroupMount && strings.HasPrefix(parts[1], "cgroup2 ") {
			found = true
		}
	}
	if scan.Err() != nil || !found || ctx.Err() != nil {
		return "", false
	}
	f2, err := os.Open("/proc/self/cgroup")
	if err != nil {
		return "", false
	}
	defer f2.Close()
	raw, err := io.ReadAll(io.LimitReader(f2, maxRead+1))
	if err != nil || len(raw) > maxRead {
		return "", false
	}
	path, ok := strings.CutPrefix(strings.TrimSpace(string(raw)), "0::")
	if !ok || !strings.HasPrefix(path, "/") || filepath.Clean(path) != path || strings.ContainsAny(path, "\n\r") {
		return "", false
	}
	return filepath.Join(cgroupMount, path), ctx.Err() == nil
}

func main() {
	var p plan
	flag.Uint64Var(&p.Peers, "peers", 10000, "hypothetical peer count; no sockets created")
	flag.Uint64Var(&p.Workers, "workers", 8, "hypothetical worker processes")
	flag.Uint64Var(&p.PerPeerKiB, "per-peer-kib", 0, "calibrated combined local memory per peer")
	flag.Uint64Var(&p.PerWorkerMiB, "per-worker-mib", 0, "calibrated fixed worker memory")
	flag.Uint64Var(&p.CoordinatorMiB, "coordinator-mib", 0, "calibrated fixed coordinator memory")
	flag.Uint64Var(&p.PortsReserved, "ports-reserved", 4096, "extra port reserve for baseline and churn")
	flag.Uint64Var(&p.RequiredCPUMilli, "cpu-milli", 0, "calibrated needed combined mCPU")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "positional input is not supported")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	// Bound reporting even if the kernel stalls a virtual-file read; no workload is running.
	// 即使内核的虚拟文件读取停滞也限制报告时间；不会运行负载。
	observed := make(chan budget, 1)
	go func() { observed <- localBudget(ctx) }()
	var b budget
	select {
	case b = <-observed:
	case <-ctx.Done():
	}
	r := calculate(p, b)
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if r.Status == "blocked" {
		os.Exit(2)
	}
}
