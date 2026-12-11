//go:build linux

package shards

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

const maxProcStatusBytes = 64 * 1024
const maxObservedFDs = 4096

type processSample struct {
	UserUS             int64  `json:"user_us"`
	SystemUS           int64  `json:"system_us"`
	RSSKiB             int64  `json:"rss_kib"`
	LifetimePeakRSSKiB int64  `json:"lifetime_peak_rss_kib"`
	FDCount            int    `json:"fd_count"`
	Unavailable        string `json:"unavailable,omitempty"`
}
type processEvidence struct {
	Before processSample `json:"before"`
	After  processSample `json:"after"`
}

func sampleOwnProcess() processSample {
	// Each process samples itself; no observer races teardown or PID reuse.
	// 每个进程读取自身状态，无需追踪可能退出或复用的 PID。
	var sample processSample
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		sample.Unavailable = "process CPU or lifetime peak RSS unavailable"
		return sample
	}
	sample.SystemUS = usage.Stime.Nano() / 1000
	sample.UserUS = usage.Utime.Nano() / 1000
	sample.LifetimePeakRSSKiB = int64(usage.Maxrss)
	status, err := os.Open("/proc/self/status")
	if err != nil {
		sample.Unavailable = "current process RSS unavailable"
		return sample
	}
	sample.RSSKiB, err = parseRSS(status)
	_ = status.Close()
	if err != nil {
		sample.Unavailable = "current process RSS unavailable"
		return sample
	}
	sample.FDCount, err = ownDescriptorCount()
	if err != nil {
		sample.Unavailable = "process FD snapshot unavailable"
	}
	return sample
}

func parseRSS(input io.Reader) (int64, error) {
	limited := &io.LimitedReader{R: input, N: maxProcStatusBytes + 1}
	scan := bufio.NewScanner(limited)
	var seen bool
	var value int64
	for scan.Scan() {
		key, rest, ok := strings.Cut(scan.Text(), ":")
		if !ok || key != "VmRSS" {
			continue
		}
		fields := strings.Fields(rest)
		if seen || len(fields) != 2 || fields[1] != "kB" {
			return 0, errors.New("invalid RSS field")
		}
		n, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil || n <= 0 {
			return 0, errors.New("invalid RSS quantity")
		}
		seen, value = true, n
	}
	if scan.Err() != nil || limited.N == 0 || !seen {
		return 0, errors.New("missing or incomplete RSS telemetry")
	}
	return value, nil
}

func ownDescriptorCount() (int, error) {
	d, err := os.Open("/proc/self/fd")
	if err != nil {
		return 0, err
	}
	defer d.Close()
	observer := strconv.FormatUint(uint64(d.Fd()), 10)
	names, err := d.Readdirnames(maxObservedFDs + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return 0, err
	}
	if len(names) > maxObservedFDs {
		return 0, errors.New("FD snapshot exceeds sampling limit")
	}
	count, found := len(names), false
	for _, name := range names {
		if name == observer {
			found = true
			count--
		}
	}
	if !found {
		return 0, errors.New("FD snapshot omitted observation descriptor")
	}
	return count, nil
}

func resourceDelta(e processEvidence, liveMinFD int) (user, system int64, err error) {
	if e.Before.Unavailable != "" || e.After.Unavailable != "" {
		return 0, 0, errors.New("one or more process observations unavailable")
	}
	// Only the first snapshot is known to cover all live peers. Earlier
	// workers can exit and their sockets close before the final observation.
	// 仅首次采样确认所有对端仍在线；末次采样前较早完成的进程可能已关闭套接字。
	if liveMinFD < 1 || e.Before.FDCount < liveMinFD || e.After.FDCount < 1 ||
		e.Before.FDCount >= maxObservedFDs || e.After.FDCount >= maxObservedFDs ||
		e.Before.RSSKiB <= 0 || e.After.RSSKiB <= 0 ||
		e.Before.LifetimePeakRSSKiB <= 0 || e.After.LifetimePeakRSSKiB < e.Before.LifetimePeakRSSKiB ||
		e.Before.UserUS < 0 || e.After.UserUS < e.Before.UserUS ||
		e.Before.SystemUS < 0 || e.After.SystemUS < e.Before.SystemUS {
		return 0, 0, errors.New("inconsistent process observations")
	}
	return e.After.UserUS - e.Before.UserUS, e.After.SystemUS - e.Before.SystemUS, nil
}

func reportResources(t *testing.T, role string, pid int, e processEvidence, minFD int) {
	t.Helper()
	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	user, system, err := resourceDelta(e, minFD)
	if err != nil {
		t.Errorf("resource evidence unavailable or invalid role=%s pid=%d: %v; snapshots=%s", role, pid, err, raw)
		return
	}
	t.Logf("resource evidence role=%s pid=%d user_cpu_delta_us=%d system_cpu_delta_us=%d snapshots=%s", role, pid, user, system, raw)
}

func TestResourceEvidenceRejectsIncompleteOrRegressedObservations(t *testing.T) {
	if rss, err := parseRSS(strings.NewReader("Name:\tlocal\nVmRSS:\t123 kB\n")); rss != 123 || err != nil {
		t.Fatal(rss, err)
	}
	for _, bad := range []string{"", "VmRSS:\t3 bytes\n", "VmRSS:\t123 kB\nVmRSS:\t124 kB\n", "VmRSS:\t123 kB\n" + strings.Repeat("x", maxProcStatusBytes)} {
		if _, err := parseRSS(strings.NewReader(bad)); err == nil {
			t.Fatal("received fabricated RSS")
		}
	}
	start := processSample{UserUS: 10, SystemUS: 20, RSSKiB: 100, LifetimePeakRSSKiB: 120, FDCount: 6}
	end := processSample{UserUS: 13, SystemUS: 25, RSSKiB: 102, LifetimePeakRSSKiB: 125, FDCount: 6}
	if user, system, err := resourceDelta(processEvidence{start, end}, 6); err != nil || user != 3 || system != 5 {
		t.Fatal(user, system, err)
	}
	for _, bad := range []processSample{
		{Unavailable: "unavailable"},
		{UserUS: 9, SystemUS: 25, RSSKiB: 102, LifetimePeakRSSKiB: 125, FDCount: 6},
		{UserUS: 13, SystemUS: 25, RSSKiB: 102, LifetimePeakRSSKiB: 119, FDCount: 6},
		{UserUS: 13, SystemUS: 25, RSSKiB: 102, LifetimePeakRSSKiB: 125, FDCount: 0},
	} {
		if _, _, err := resourceDelta(processEvidence{start, bad}, 6); err == nil {
			t.Fatal("received fabricated process delta")
		}
	}
}

func TestResourceEvidenceAcceptsFDReleaseAfterTimedWork(t *testing.T) {
	start := processSample{UserUS: 10, SystemUS: 20, RSSKiB: 100, LifetimePeakRSSKiB: 120, FDCount: 42}
	end := processSample{UserUS: 13, SystemUS: 25, RSSKiB: 102, LifetimePeakRSSKiB: 125, FDCount: 26}
	if user, system, err := resourceDelta(processEvidence{start, end}, 33); err != nil || user != 3 || system != 5 {
		t.Fatalf("valid post-aggregate descriptor decrease rejected: %d/%d %v", user, system, err)
	}
	for _, count := range []int{0, 32, maxObservedFDs} {
		before := start
		before.FDCount = count
		if _, _, err := resourceDelta(processEvidence{before, end}, 33); err == nil {
			t.Fatalf("invalid live baseline FD count accepted: %d", count)
		}
	}
}
