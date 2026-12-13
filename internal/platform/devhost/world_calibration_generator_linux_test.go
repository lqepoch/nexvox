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
	"runtime"
	"strconv"
	"strings"
	"sync"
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

type wssKernelSocket struct {
	source string
	inode  uint64
}

type wssProcessSample struct {
	user, system, start, rss, hwm uint64
}

type linuxWorldWSSWitness struct {
	mu                         sync.Mutex
	dut                        int
	endpoint                   string
	generatorBefore, dutBefore wssProcessSample
	gcBefore                   uint32
	sockets                    []wssKernelSocket
	sources                    map[string]struct{}
	inodes                     map[uint64]struct{}
	limits                     wssWitnessLimits
	accepted                   map[string]uint64
}

type wssWitnessLimits struct {
	fdEntries int
	tcpBytes  int64
}

func formalWSSWitnessLimits(peers int) (wssWitnessLimits, bool) {
	// The larger shape exercises offline accounting only; it does not open a load profile.
	// 较大规模仅用于离线核对测试，不会开放负载模式。
	switch peers {
	case worldCalibrationPeers:
		return wssWitnessLimits{128, 128 * 1024}, true
	case 1000:
		return wssWitnessLimits{1096, 128*1024 + 2*(1000-worldCalibrationPeers)*256}, true
	default:
		return wssWitnessLimits{}, false
	}
}

func init() {
	newWorldWSSWitness = func(t *testing.T, pid int, endpoint netip.AddrPort, peers int) worldWSSWitness {
		t.Helper()
		limits, known := formalWSSWitnessLimits(peers)
		if !known || !ownsCalibrationListener(pid, os.Getpid(), endpoint.String()) {
			t.Fatal("missing owned formal WSS DUT listener evidence")
		}
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		return &linuxWorldWSSWitness{dut: pid, endpoint: fmt.Sprintf("0100007F:%04X", endpoint.Port()),
			generatorBefore: readWSSProcess(t, os.Getpid()), dutBefore: readWSSProcess(t, pid), gcBefore: mem.NumGC,
			sockets: make([]wssKernelSocket, peers), sources: make(map[string]struct{}, peers),
			inodes: make(map[uint64]struct{}, peers), limits: limits}
	}
}

func (w *linuxWorldWSSWitness) record(index int, conn net.Conn) error {
	c, ok := conn.(*net.TCPConn)
	if !ok || index < 0 || index >= len(w.sockets) {
		return errors.New("unexpected WSS kernel socket")
	}
	addr, ok := c.LocalAddr().(*net.TCPAddr)
	if !ok || !addr.IP.Equal(net.IPv4(127, 0, 0, 1)) || addr.Port <= 0 || addr.Port > 65535 {
		return errors.New("unexpected WSS source")
	}
	raw, err := c.SyscallConn()
	if err != nil {
		return errors.New("missing bound WSS descriptor")
	}
	var st syscall.Stat_t
	var statErr error
	if err := raw.Control(func(fd uintptr) { statErr = syscall.Fstat(int(fd), &st) }); err != nil ||
		statErr != nil || st.Mode&syscall.S_IFMT != syscall.S_IFSOCK || st.Ino == 0 {
		return errors.New("missing bound WSS inode")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	source := fmt.Sprintf("0100007F:%04X", addr.Port)
	if _, exists := w.inodes[st.Ino]; exists {
		return errors.New("duplicate WSS kernel inode")
	}
	if _, exists := w.sources[source]; exists {
		return errors.New("duplicate WSS source tuple")
	}
	if w.sockets[index].inode != 0 {
		return errors.New("duplicate WSS peer")
	}
	w.sockets[index] = wssKernelSocket{source, st.Ino}
	w.sources[source] = struct{}{}
	w.inodes[st.Ino] = struct{}{}
	return nil
}

func (w *linuxWorldWSSWitness) checkpoint(t *testing.T, phase string) {
	t.Helper()
	w.mu.Lock()
	sockets := append([]wssKernelSocket(nil), w.sockets...)
	w.mu.Unlock()
	self := os.Getpid()
	if !directCalibrationChild(fmt.Sprintf("/proc/%d", w.dut), self) {
		t.Fatal("lost direct owned WSS DUT")
	}
	genFDs := readWSSInodes(t, self, w.limits.fdEntries)
	dutFDs := readWSSInodes(t, w.dut, w.limits.fdEntries)
	file, err := os.Open(fmt.Sprintf("/proc/%d/net/tcp", self))
	if err != nil {
		t.Fatal("missing owned Linux TCP observation")
	}
	defer file.Close()
	inbound, err := matchWSSKernelPairs(file, w.limits, w.endpoint, sockets, genFDs, dutFDs)
	if err != nil {
		t.Fatal(err)
	}
	if phase == "warmup" {
		w.accepted = inbound
	} else {
		for source, inode := range inbound {
			if w.accepted[source] != inode {
				t.Fatal("formal WSS accepted inode changed after warmup")
			}
		}
	}
	gen, dut := readWSSProcess(t, self), readWSSProcess(t, w.dut)
	if gen.start != w.generatorBefore.start || dut.start != w.dutBefore.start ||
		gen.user < w.generatorBefore.user || gen.system < w.generatorBefore.system ||
		dut.user < w.dutBefore.user || dut.system < w.dutBefore.system {
		t.Fatal("inconsistent owned process samples")
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	t.Logf("world_wss_checkpoint=%s established_pairs=%d generator_user_ticks=%d generator_system_ticks=%d generator_rss_kib=%d generator_peak_rss_kib=%d generator_gc_cycles=%d dut_user_ticks=%d dut_system_ticks=%d dut_rss_kib=%d dut_peak_rss_kib=%d dut_gc=incomplete_not_observed",
		phase, len(inbound), gen.user-w.generatorBefore.user, gen.system-w.generatorBefore.system, gen.rss, gen.hwm,
		mem.NumGC-w.gcBefore, dut.user-w.dutBefore.user, dut.system-w.dutBefore.system, dut.rss, dut.hwm)
}

// matchWSSKernelPairs checks only known tuples and refuses incomplete or aliased pairs.
// matchWSSKernelPairs 仅核对已知元组，拒绝不完整或重复别名连接对。
func matchWSSKernelPairs(r io.Reader, limits wssWitnessLimits, endpoint string, sockets []wssKernelSocket, genFDs, dutFDs map[uint64]struct{}) (map[string]uint64, error) {
	want, ok := formalWSSWitnessLimits(len(sockets))
	if !ok || want != limits || endpoint == "" || len(genFDs) > limits.fdEntries || len(dutFDs) > limits.fdEntries {
		return nil, errors.New("invalid WSS observation bounds")
	}
	pending := make(map[string]wssKernelSocket, len(sockets))
	clientIDs := make(map[uint64]struct{}, len(sockets))
	for _, sock := range sockets {
		_, open := genFDs[sock.inode]
		if !open || sock.inode == 0 || sock.source == "" || sock.source == endpoint || pending[sock.source].inode != 0 {
			return nil, errors.New("invalid or missing owned WSS generator socket")
		}
		if _, reused := clientIDs[sock.inode]; reused {
			return nil, errors.New("aliased WSS generator inode")
		}
		pending[sock.source] = sock
		clientIDs[sock.inode] = struct{}{}
	}
	outbound := make(map[string]bool, len(sockets))
	inbound := make(map[string]uint64, len(sockets))
	serverIDs := make(map[uint64]struct{}, len(sockets))
	limited := &io.LimitedReader{R: r, N: limits.tcpBytes + 1}
	scan := bufio.NewScanner(limited)
	for scan.Scan() {
		f := strings.Fields(scan.Text())
		if len(f) < 10 || f[3] != "01" {
			continue
		}
		if sock, ok := pending[f[1]]; ok && f[2] == endpoint {
			inode, err := strconv.ParseUint(f[9], 10, 64)
			if err != nil || inode != sock.inode || outbound[f[1]] {
				return nil, errors.New("WSS generator tuple does not match its recorded inode")
			}
			outbound[f[1]] = true
		}
		if _, ok := pending[f[2]]; ok && f[1] == endpoint {
			inode, err := strconv.ParseUint(f[9], 10, 64)
			_, owned := dutFDs[inode]
			_, client := clientIDs[inode]
			_, reused := serverIDs[inode]
			if err != nil || !owned || client || reused || inode == 0 || inbound[f[2]] != 0 {
				return nil, errors.New("WSS accepted tuple does not have a distinct owned DUT inode")
			}
			inbound[f[2]] = inode
			serverIDs[inode] = struct{}{}
		}
	}
	if scan.Err() != nil || limited.N == 0 {
		return nil, errors.New("owned Linux TCP observation exceeded bounds")
	}
	if len(outbound) != len(sockets) || len(inbound) != len(sockets) {
		return nil, errors.New("incomplete simultaneous WSS kernel evidence")
	}
	return inbound, nil
}

func readWSSInodes(t *testing.T, pid, fdBound int) map[uint64]struct{} {
	t.Helper()
	base := fmt.Sprintf("/proc/%d/fd", pid)
	dir, err := os.Open(base)
	if err != nil {
		t.Fatal("missing owned process descriptor census")
	}
	defer dir.Close()
	names, err := dir.Readdirnames(fdBound + 1)
	if (err != nil && !errors.Is(err, io.EOF)) || len(names) > fdBound {
		t.Fatal("owned process descriptor census exceeded bounds")
	}
	inodes := make(map[uint64]struct{}, len(names))
	for _, name := range names {
		link, _ := os.Readlink(base + "/" + name)
		value, prefix := strings.CutPrefix(link, "socket:[")
		value, suffix := strings.CutSuffix(value, "]")
		if n, err := strconv.ParseUint(value, 10, 64); prefix && suffix && err == nil && n != 0 {
			inodes[n] = struct{}{}
		}
	}
	return inodes
}

func scanWSSProc(t *testing.T, path string, limit int64, visit func(string)) {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal("missing owned Linux process observation")
	}
	defer file.Close()
	limited := &io.LimitedReader{R: file, N: limit + 1}
	scan := bufio.NewScanner(limited)
	for scan.Scan() {
		visit(scan.Text())
	}
	if scan.Err() != nil || limited.N == 0 {
		t.Fatal("owned Linux process observation exceeded bounds")
	}
}

func readWSSProcess(t *testing.T, pid int) wssProcessSample {
	t.Helper()
	var sample wssProcessSample
	base := fmt.Sprintf("/proc/%d", pid)
	scanWSSProc(t, base+"/stat", 4096, func(line string) {
		last := strings.LastIndex(line, ") ")
		if last < 0 {
			t.Fatal("invalid owned process stat")
		}
		f := strings.Fields(line[last+2:])
		if len(f) <= 19 {
			t.Fatal("short owned process stat")
		}
		for _, item := range []struct {
			field int
			val   *uint64
		}{{11, &sample.user}, {12, &sample.system}, {19, &sample.start}} {
			n, err := strconv.ParseUint(f[item.field], 10, 64)
			if err != nil {
				t.Fatal("invalid owned process CPU or identity observation")
			}
			*item.val = n
		}
	})
	scanWSSProc(t, base+"/status", 16*1024, func(line string) {
		f := strings.Fields(line)
		if len(f) == 3 && f[2] == "kB" {
			n, _ := strconv.ParseUint(f[1], 10, 64)
			switch f[0] {
			case "VmRSS:":
				sample.rss = n
			case "VmHWM:":
				sample.hwm = n
			}
		}
	})
	if sample.start == 0 || sample.rss == 0 || sample.hwm == 0 {
		t.Fatal("incomplete owned Linux identity or RSS observation")
	}
	return sample
}

func TestFormalWSSWitnessOfflineThousand(t *testing.T) {
	const peers = 1000
	const endpoint = "0100007F:FFFF"
	limits, ok := formalWSSWitnessLimits(peers)
	legacy, legacyOK := formalWSSWitnessLimits(worldCalibrationPeers)
	if !ok || !legacyOK || legacy.fdEntries != 128 || legacy.tcpBytes != 128*1024 ||
		limits.fdEntries != 1096 || limits.tcpBytes <= 128*1024 {
		t.Fatal("unexpected closed witness limits")
	}
	if _, ok := formalWSSWitnessLimits(peers + 1); ok {
		t.Fatal("unexpected witness width accepted")
	}
	sockets := make([]wssKernelSocket, peers)
	generator := make(map[uint64]struct{}, peers)
	dut := make(map[uint64]struct{}, peers)
	row := func(from, to string, inode uint64) string {
		return fmt.Sprintf("0: %s %s 01 %s 00:00000000 00000000 1000 0 %d 1 0000000000000000 20 4 0 10 -1\n",
			from, to, "00000000:00000000", inode)
	}
	var tcp strings.Builder
	for i := range sockets {
		source := fmt.Sprintf("0100007F:%04X", 20000+i)
		clientID, serverID := uint64(10_000+i), uint64(20_000+i)
		sockets[i] = wssKernelSocket{source, clientID}
		generator[clientID], dut[serverID] = struct{}{}, struct{}{}
		tcp.WriteString(row(source, endpoint, clientID))
		tcp.WriteString(row(endpoint, source, serverID))
	}
	wire := tcp.String()
	if len(wire) <= int(legacy.tcpBytes) {
		t.Fatal("offline fixture did not cross the previous proc byte ceiling")
	}
	// The unrelated HTTPS control connection is not a counted WebSocket.
	// 无关的 HTTPS 控制连接不计入 WebSocket。
	wire += row("0100007F:8000", endpoint, 40_000) + row(endpoint, "0100007F:8000", 40_001)
	got, err := matchWSSKernelPairs(strings.NewReader(wire), limits, endpoint, sockets, generator, dut)
	if err != nil || len(got) != peers {
		t.Fatalf("offline witness got %d pairs: %v", len(got), err)
	}
	for i, s := range sockets {
		if got[s.source] != uint64(20_000+i) {
			t.Fatal("wrong paired local inode")
		}
	}
	for _, tc := range []struct {
		name, input string
	}{
		{"duplicate tuple", wire + row(sockets[0].source, endpoint, sockets[0].inode)},
		{"foreign accepted FD", strings.Replace(wire, row(endpoint, sockets[1].source, 20_001), row(endpoint, sockets[1].source, 40_001), 1)},
		{"aliased accepted FD", strings.Replace(wire, row(endpoint, sockets[1].source, 20_001), row(endpoint, sockets[1].source, 20_000), 1)},
		{"foreign target", strings.Replace(wire, row(sockets[0].source, endpoint, sockets[0].inode), row(sockets[0].source, "0100007F:FFFE", sockets[0].inode), 1)},
		{"oversize proc table", wire + strings.Repeat("unrelated\n", int(limits.tcpBytes)/10+1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := matchWSSKernelPairs(strings.NewReader(tc.input), limits, endpoint, sockets, generator, dut); err == nil {
				t.Fatal("invalid kernel evidence accepted")
			}
		})
	}
	delete(generator, sockets[0].inode)
	if _, err := matchWSSKernelPairs(strings.NewReader(wire), limits, endpoint, sockets, generator, dut); err == nil {
		t.Fatal("missing generator FD accepted")
	}
}
