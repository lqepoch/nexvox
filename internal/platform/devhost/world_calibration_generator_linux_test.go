//go:build linux

package devhost

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const calibrationWorkerMode = "NEXVOX_OWNED_WORLD_CALIBRATION_WORKER"
const calibrationWireLimit = 2048

type calibrationWorkerJob struct {
	Address string
	Token   string
	Owner   int
	DUT     int
}
type calibrationWorkerLedger struct {
	Warmup string
	Data   [worldCalibrationEvents]string
	End    string
}
type calibrationWorkerReport struct {
	PID        int
	Phase      string
	Peers      int
	Callbacks  int
	ElapsedNS  int64
	FDs        int
	UserUS     int64
	SystemUS   int64
	PeakRSSKiB int64
}

func TestActualNexVoxWorldSeparateGenerator(t *testing.T) {
	if os.Getenv("NEXVOX_LOCAL_WORLD_SPLIT_CALIBRATION") != "1" {
		t.Skip("opt-in separate generator calibration")
	}
	const peers, events = worldCalibrationPeers, worldCalibrationEvents
	binary, fixture, token := prepareWorldCalibration(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	genCtx, stopGenerator := context.WithCancel(ctx)
	defer stopGenerator()
	host := exec.CommandContext(ctx, binary, "--mode", "local", "--fixture", fixture, "--bind", "127.0.0.1:0")
	host.Env = []string{logLevelEnv + "=Low"}
	ready := &stdoutCapture{ready: make(chan string, 1)}
	host.Stdout, host.Stderr = ready, io.Discard
	if host.Start() != nil {
		t.Fatal("start owned formal executable")
	}
	hostExited := make(chan error, 1)
	go func() {
		result := host.Wait()
		stopGenerator()
		hostExited <- result
		close(hostExited)
	}()
	stopped := false
	defer func() {
		if !stopped {
			_ = host.Process.Kill()
			<-hostExited
		}
	}()
	var address string
	select {
	case origin := <-ready.ready:
		address = strings.TrimPrefix(origin, "http://")
		if origin != "http://"+address || !ownsCalibrationListener(host.Process.Pid, os.Getpid(), address) {
			t.Fatal("formal loopback listener did not match its owned process")
		}
	case <-hostExited:
		stopped = true
		t.Fatal("owned formal executable stopped before readiness")
	case <-ctx.Done():
		t.Fatal("formal executable readiness timeout")
	}

	inputRead, inputWrite, err := os.Pipe()
	if err != nil {
		t.Fatal("create job pipe")
	}
	defer inputRead.Close()
	defer inputWrite.Close()
	reportRead, reportWrite, err := os.Pipe()
	if err != nil {
		t.Fatal("create report pipe")
	}
	defer reportRead.Close()
	defer reportWrite.Close()
	self, err := os.Executable()
	if err != nil {
		t.Fatal("identify test executable")
	}
	worker := exec.CommandContext(genCtx, self, "-test.run=^TestOwnedWorldCalibrationWorker$", "-test.timeout=19s")
	worker.Env = []string{calibrationWorkerMode + "=1"}
	worker.ExtraFiles = []*os.File{inputRead, reportWrite}
	worker.Stdout, worker.Stderr = io.Discard, io.Discard
	if worker.Start() != nil {
		t.Fatal("start owned generator process")
	}
	_ = inputRead.Close()
	_ = reportWrite.Close()
	reaped := false
	defer func() {
		if !reaped {
			_ = worker.Process.Kill()
			_ = worker.Wait()
		}
	}()
	deadline, _ := ctx.Deadline()
	if inputWrite.SetWriteDeadline(deadline) != nil || reportRead.SetReadDeadline(deadline) != nil {
		t.Fatal("bound private control pipes")
	}
	reportIn := bufio.NewScanner(reportRead)
	reportIn.Buffer(make([]byte, calibrationWireLimit), calibrationWireLimit)
	report := func(phase string) calibrationWorkerReport {
		t.Helper()
		var value calibrationWorkerReport
		if !reportIn.Scan() || json.Unmarshal(reportIn.Bytes(), &value) != nil || value.PID != worker.Process.Pid ||
			value.Phase != phase || value.Peers != peers {
			t.Fatalf("missing or invalid generator report: want %s, got %s", phase, calibrationReportPhase(value.Phase))
		}
		return value
	}
	if json.NewEncoder(inputWrite).Encode(calibrationWorkerJob{address, token, os.Getpid(), host.Process.Pid}) != nil {
		t.Fatal("send private bounded generator job")
	}
	subscribed := report("subscribed")

	httpClient := &http.Client{Transport: &http.Transport{Proxy: nil},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Timeout:       2 * time.Second}
	defer httpClient.CloseIdleConnections()
	publish := func(body string) (string, time.Duration) {
		t.Helper()
		b, err := json.Marshal(map[string]string{"body": body})
		if err != nil {
			t.Fatal("encode fixed calibration body")
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+worldDirectPath, bytes.NewReader(b))
		if err != nil {
			t.Fatal("create owned Class A request")
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		start := time.Now()
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatal("owned Class A request failed; no retry")
		}
		defer resp.Body.Close()
		var wire tradeWireResponse
		if resp.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(resp.Body, calibrationWireLimit)).Decode(&wire) != nil ||
			wire.Status != "published" || !validCalibrationID(wire.ID) {
			t.Fatal("owned Class A publication not confirmed; no retry")
		}
		return wire.ID, time.Since(start)
	}
	var ledger calibrationWorkerLedger
	ledger.Warmup, _ = publish(worldCalibrationWarmup)
	send := json.NewEncoder(inputWrite)
	if send.Encode(ledger.Warmup) != nil {
		t.Fatal("send warmup receipt")
	}
	warmed := report("warmed")
	if warmed.Callbacks != peers || warmed.FDs < peers || !ownsCalibrationListener(host.Process.Pid, os.Getpid(), address) {
		t.Fatal("owned generator warmup or listener provenance failed")
	}
	dutFDs, err := countCalibrationFDs(host.Process.Pid)
	if err != nil || dutFDs < peers+1 {
		t.Fatal("bounded DUT connection FD evidence unavailable")
	}
	epoch := time.Now()
	var maxACK time.Duration
	for i := range events {
		timer := time.NewTimer(time.Until(epoch.Add(time.Duration(i) * 500 * time.Millisecond)))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			t.Fatal("phase timeout before Class A request")
		}
		var ack time.Duration
		ledger.Data[i], ack = publish(worldCalibrationBody(i))
		maxACK = max(ack, maxACK)
	}
	ledger.End, _ = publish(worldCalibrationTerminal)
	if send.Encode(ledger) != nil || inputWrite.Close() != nil {
		t.Fatal("send complete confirmed publication ledger")
	}
	done := report("done")
	window := time.Since(epoch)
	if done.Callbacks != peers*events || done.ElapsedNS <= 0 || done.UserUS < 0 ||
		done.SystemUS < 0 || done.PeakRSSKiB <= 0 || done.FDs < peers || reportIn.Scan() || reportIn.Err() != nil {
		t.Fatal("invalid terminal reconciliation or process evidence")
	}
	err = worker.Wait()
	reaped = true
	if err != nil {
		t.Fatal("owned generator process did not exit cleanly")
	}
	httpClient.CloseIdleConnections()
	if host.Process.Signal(os.Interrupt) != nil {
		t.Fatal("stop owned formal process")
	}
	select {
	case err := <-hostExited:
		stopped = true
		if err != nil {
			t.Fatal("owned formal process did not exit cleanly")
		}
	case <-ctx.Done():
		t.Fatal("owned formal process shutdown timeout")
	}
	usage, ok := host.ProcessState.SysUsage().(*syscall.Rusage)
	if !ok || usage.Maxrss <= 0 {
		t.Fatal("DUT lifetime process evidence unavailable")
	}
	t.Logf("local_only=true same_host=true fixture_accounts=1 sockets=%d warmup=%d timed_http=%d timed_unique=%d terminal=%d missing=0 duplicate=0 unexpected=0 through_terminal=true http_ack_max=%s parent_start_to_report=%s worker_setup=%s worker_warmup_to_terminal=%s dut_pid=%d dut_live_fds=%d dut_lifetime_cpu_us=%d dut_lifetime_peak_rss_kib=%d generator_pid=%d generator_live_fds=%d generator_cpu_us_at_terminal=%d generator_lifetime_peak_rss_kib_at_terminal=%d",
		peers, warmed.Callbacks, events, done.Callbacks, peers, maxACK, window,
		time.Duration(subscribed.ElapsedNS), time.Duration(done.ElapsedNS), host.Process.Pid, dutFDs,
		host.ProcessState.UserTime().Microseconds()+host.ProcessState.SystemTime().Microseconds(), usage.Maxrss,
		done.PID, done.FDs, done.UserUS+done.SystemUS, done.PeakRSSKiB)
}

func TestOwnedWorldCalibrationWorker(t *testing.T) {
	if os.Getenv(calibrationWorkerMode) != "1" {
		t.Skip("private generator subprocess only")
	}
	// Re-register inherited anonymous pipes in this process's I/O poller.
	// 在本进程的 I/O 轮询器中重新注册继承的匿名管道。
	if syscall.SetNonblock(3, true) != nil || syscall.SetNonblock(4, true) != nil {
		t.Fatal("make inherited generator pipes pollable")
	}
	jobPipe, reportPipe := os.NewFile(3, "calibration-job"), os.NewFile(4, "calibration-report")
	if jobPipe == nil || reportPipe == nil {
		t.Fatal("missing private generator pipes")
	}
	defer jobPipe.Close()
	defer reportPipe.Close()
	var pipes [2]string
	for i, f := range []*os.File{jobPipe, reportPipe} {
		info, err := f.Stat()
		link, linkErr := os.Readlink("/proc/self/fd/" + strconv.FormatUint(uint64(f.Fd()), 10))
		if err != nil || info.Mode()&os.ModeNamedPipe == 0 || linkErr != nil ||
			!strings.HasPrefix(link, "pipe:[") || !strings.HasSuffix(link, "]") {
			t.Fatal("requires inherited anonymous pipes")
		}
		pipes[i] = link
	}
	if pipes[0] == pipes[1] {
		t.Fatal("generator requires distinct input and report pipes")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 17*time.Second)
	defer cancel()
	output := json.NewEncoder(reportPipe)
	report := func(r calibrationWorkerReport) {
		t.Helper()
		r.PID, r.Peers = os.Getpid(), worldCalibrationPeers
		if output.Encode(r) != nil {
			t.Fatal("write bounded worker evidence")
		}
	}
	stage := "worker_pipe_failure"
	defer func() {
		if t.Failed() {
			report(calibrationWorkerReport{Phase: stage})
		}
	}()
	deadline, _ := ctx.Deadline()
	if jobPipe.SetReadDeadline(deadline) != nil || reportPipe.SetWriteDeadline(deadline) != nil {
		t.Fatal("bound worker control operations")
	}
	stage = "worker_job_failure"
	parse := bufio.NewScanner(jobPipe)
	parse.Buffer(make([]byte, calibrationWireLimit), calibrationWireLimit)
	read := func(out any) {
		t.Helper()
		if !parse.Scan() || json.Unmarshal(parse.Bytes(), out) != nil {
			t.Fatal("invalid bounded worker message")
		}
	}
	var job calibrationWorkerJob
	read(&job)
	if _, ok := calibrationEndpoint(job.Address); !ok || job.Owner != os.Getppid() ||
		!ownsCalibrationListener(job.DUT, job.Owner, job.Address) {
		t.Fatal("invalid inherited endpoint or owner")
	}
	if _, ok := localCredentialDigest(job.Token); !ok {
		t.Fatal("invalid synthetic calibration credential")
	}
	stage = "worker_subscribe_failure"

	var inboxes [worldCalibrationPeers]<-chan worldCalibrationFrame
	var failures atomic.Int64
	setup := time.Now()
	for i := range inboxes {
		var used atomic.Bool
		dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
			if addr != job.Address || network != "tcp" || !used.CompareAndSwap(false, true) || os.Getppid() != job.Owner ||
				!ownsCalibrationListener(job.DUT, job.Owner, job.Address) {
				return nil, errors.New("unapproved generator dial")
			}
			return (&net.Dialer{}).DialContext(ctx, "tcp4", job.Address)
		}
		var closePeer func()
		inboxes[i], closePeer = startWorldCalibrationPeer(t, ctx, "http://"+job.Address, job.Token, i, &failures, dial)
		defer closePeer()
	}
	report(calibrationWorkerReport{Phase: "subscribed", ElapsedNS: time.Since(setup).Nanoseconds()})
	stage = "worker_warmup_failure"
	var warmup string
	read(&warmup)
	if !validCalibrationID(warmup) {
		t.Fatal("invalid warmup receipt")
	}
	start := time.Now()
	for _, inbox := range inboxes {
		frame := awaitSDKResult(t, ctx, inbox, "generator warmup")
		if frame.id != warmup || frame.body != worldCalibrationWarmup {
			t.Fatal("unexpected warmup publication")
		}
	}
	fds, err := countCalibrationFDs(os.Getpid())
	if err != nil {
		t.Fatal("generator descriptor observation unavailable")
	}
	report(calibrationWorkerReport{Phase: "warmed", Callbacks: worldCalibrationPeers, FDs: fds})
	stage = "worker_terminal_failure"
	var ledger calibrationWorkerLedger
	read(&ledger)
	if ledger.Warmup != warmup || !validCalibrationID(ledger.End) || ledger.End == warmup {
		t.Fatal("invalid terminal ledger")
	}
	ids := map[string]int{}
	for i, id := range ledger.Data {
		if _, exists := ids[id]; exists || id == warmup || id == ledger.End || !validCalibrationID(id) {
			t.Fatal("invalid data receipt ledger")
		}
		ids[id] = i
	}
	total := 0
	last := start
	for _, inbox := range inboxes {
		var seen uint16
		for {
			frame := awaitSDKResult(t, ctx, inbox, "generator publication or terminal")
			if frame.id == ledger.End && frame.body == worldCalibrationTerminal {
				if seen != (1<<worldCalibrationEvents)-1 {
					t.Fatal("generator observed missing delivery before terminal")
				}
				if frame.at.After(last) {
					last = frame.at
				}
				break
			}
			index, known := ids[frame.id]
			bit := uint16(1 << index)
			if !known || seen&bit != 0 || frame.body != worldCalibrationBody(index) {
				t.Fatal("generator observed an unexpected or duplicate delivery")
			}
			seen |= bit
			total++
		}
	}
	if failures.Load() != 0 {
		t.Fatal("generator SDK or bounded callback error")
	}
	var usage syscall.Rusage
	fds, err = countCalibrationFDs(os.Getpid())
	if err != nil || syscall.Getrusage(syscall.RUSAGE_SELF, &usage) != nil {
		t.Fatal("generator process evidence unavailable")
	}
	report(calibrationWorkerReport{Phase: "done", Callbacks: total, ElapsedNS: last.Sub(start).Nanoseconds(),
		FDs: fds, UserUS: usage.Utime.Nano() / 1000, SystemUS: usage.Stime.Nano() / 1000, PeakRSSKiB: usage.Maxrss})
}

func calibrationEndpoint(raw string) (netip.AddrPort, bool) {
	address, err := netip.ParseAddrPort(raw)
	return address, err == nil && address.Addr() == netip.MustParseAddr("127.0.0.1") && address.Port() != 0 && address.String() == raw
}

func validCalibrationID(s string) bool {
	suffix, ok := strings.CutPrefix(s, "local-")
	if !ok || len(suffix) != 32 {
		return false
	}
	for _, c := range suffix {
		if (c < 'a' || c > 'f') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

func countCalibrationFDs(pid int) (int, error) {
	dir, err := os.Open("/proc/" + strconv.Itoa(pid) + "/fd")
	if err != nil {
		return 0, err
	}
	defer dir.Close()
	names, err := dir.Readdirnames(129)
	if err != nil && !errors.Is(err, io.EOF) {
		return 0, err
	}
	if len(names) > 128 {
		return 0, errors.New("descriptor observation limit")
	}
	n := len(names)
	if pid == os.Getpid() {
		n--
	}
	return n, nil
}

func ownsCalibrationListener(pid, parent int, raw string) bool {
	address, ok := calibrationEndpoint(raw)
	if !ok || pid <= 0 || parent <= 0 || pid == parent {
		return false
	}
	proc := "/proc/" + strconv.Itoa(pid)
	if !directCalibrationChild(proc, parent) {
		return false
	}
	table, err := os.Open(proc + "/net/tcp")
	if err != nil {
		return false
	}
	defer table.Close()
	limit := &io.LimitedReader{R: table, N: 128*1024 + 1}
	scanner := bufio.NewScanner(limit)
	target := fmt.Sprintf("0100007F:%04X", address.Port())
	inode := ""
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) > 9 && fields[1] == target && fields[2] == "00000000:0000" && fields[3] == "0A" {
			if inode != "" || len(fields[9]) > 20 {
				return false
			}
			n, err := strconv.ParseUint(fields[9], 10, 64)
			if err != nil || n == 0 {
				return false
			}
			inode = fields[9]
		}
	}
	if inode == "" || scanner.Err() != nil || limit.N == 0 {
		return false
	}
	dir, err := os.Open(proc + "/fd")
	if err != nil {
		return false
	}
	defer dir.Close()
	names, err := dir.Readdirnames(129)
	if (err != nil && !errors.Is(err, io.EOF)) || len(names) > 128 {
		return false
	}
	for _, fd := range names {
		if target, err := os.Readlink(proc + "/fd/" + fd); err == nil && target == "socket:["+inode+"]" {
			return true
		}
	}
	return false
}

// directCalibrationChild excludes unrelated loopback services even in the same namespace.
// directCalibrationChild 排除同一网络命名空间内的无关回环服务。
func directCalibrationChild(proc string, parent int) bool {
	status, err := os.Open(proc + "/status")
	if err != nil {
		return false
	}
	defer status.Close()
	limit := &io.LimitedReader{R: status, N: 16*1024 + 1}
	scan := bufio.NewScanner(limit)
	matched := false
	for scan.Scan() {
		if val, ok := strings.CutPrefix(scan.Text(), "PPid:"); ok {
			n, err := strconv.Atoi(strings.TrimSpace(val))
			if matched || err != nil || n != parent {
				return false
			}
			matched = true
		}
	}
	return matched && scan.Err() == nil && limit.N != 0
}

func calibrationReportPhase(raw string) string {
	switch raw {
	case "subscribed", "warmed", "done", "worker_pipe_failure", "worker_job_failure",
		"worker_subscribe_failure", "worker_warmup_failure", "worker_terminal_failure":
		return raw
	default:
		return "unknown"
	}
}
