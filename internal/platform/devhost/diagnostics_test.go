//go:build linux || darwin

package devhost

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestActualLocalDiagnosticsPreserveCLI(t *testing.T) {
	file, token := writeFixture(t, true, true)
	binary := filepath.Join(t.TempDir(), "nexvox-local")
	buildCtx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	build := exec.CommandContext(buildCtx, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", binary, "../../../cmd/nexvox-local")
	output, err := build.CombinedOutput()
	cancel()
	if err != nil {
		t.Fatalf("build local executable: %v\n%s", err, output)
	}
	const unset = "<unset>"
	command := func(level string, args ...string) *exec.Cmd {
		cmd := exec.CommandContext(t.Context(), binary, args...)
		for _, pair := range os.Environ() {
			if k, _, _ := strings.Cut(pair, "="); !strings.EqualFold(k, logLevelEnv) {
				cmd.Env = append(cmd.Env, pair)
			}
		}
		if level != unset {
			cmd.Env = append(cmd.Env, logLevelEnv+"="+level)
		}
		return cmd
	}
	names := func(t *testing.T, stderr string) []string {
		t.Helper()
		if strings.Contains(stderr, token) || strings.Contains(stderr, file) || strings.Contains(stderr, "127.0.0.1") {
			t.Fatal("diagnostics include private/runtime identifiers")
		}
		var want []string
		if stderr == "" {
			return want
		}
		for _, line := range strings.Split(strings.TrimSuffix(stderr, "\n"), "\n") {
			var record struct {
				Time      time.Time `json:"time"`
				Component string    `json:"component"`
				Severity  string    `json:"severity"`
				Event     string    `json:"event"`
				Reason    string    `json:"reason"`
			}
			decoder := json.NewDecoder(strings.NewReader(line))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&record); err != nil || record.Time.IsZero() {
				t.Fatalf("invalid structured diagnostic: %v", err)
			}
			if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
				t.Fatal("diagnostic contains additional values")
			}
			want = append(want, record.Component+"/"+record.Severity+"/"+record.Event+"/"+record.Reason)
		}
		return want
	}
	for _, level := range []string{unset, "Off", "Low", "Medium", "High", "Full"} {
		t.Run(level, func(t *testing.T) {
			host := command(level, "--fixture", file, "--bind", "127.0.0.1:0")
			stdout := &stdoutCapture{ready: make(chan string, 1)}
			var stderr bytes.Buffer
			host.Stdout, host.Stderr = stdout, &stderr
			if err := host.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- host.Wait(); close(done) }()
			t.Cleanup(func() { _ = host.Process.Kill(); <-done })
			var endpoint string
			select {
			case endpoint = <-stdout.ready:
			case err := <-done:
				t.Fatalf("process stopped before handshake: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("missing handshake")
			}
			raw, matched := strings.CutPrefix(endpoint, "http://")
			addr, err := netip.ParseAddrPort(raw)
			if !matched || err != nil || addr.Addr() != netip.MustParseAddr("127.0.0.1") || addr.Port() == 0 {
				t.Fatal("invalid stdout endpoint")
			}
			if err := host.Process.Signal(os.Interrupt); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("process failed bounded drain")
			}
			if stdout.String() != endpoint+"\n" {
				t.Fatal("diagnostic polluted stdout")
			}
			var expected []string
			if level != "Off" {
				expected = append(expected, "platform/info/module_started/")
				if level == "Full" || level == "High" {
					expected = append(expected, "operations/info/state_transition/")
				}
				expected = append(expected, "platform/info/module_stopped/")
			}
			if got := names(t, stderr.String()); !slices.Equal(got, expected) {
				t.Fatalf("unexpected diagnostic order: %v", got)
			}
		})
	}
	const injected = "secret\nprivate-level"
	for _, level := range []string{"", injected} {
		cmd := command(level, "--fixture", file)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		got, err := cmd.Output()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 || len(got) != 0 || stderr.String() != "invalid diagnostic verbosity\n" {
			t.Fatal("invalid level did not fail with a fixed safe CLI diagnostic")
		}
	}
	owned, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer owned.Close()
	for _, level := range []string{"Off", "Low"} {
		var stderr bytes.Buffer
		cmd := command(level, "--fixture", file, "--bind", owned.Addr().String())
		cmd.Stderr = &stderr
		got, err := cmd.Output()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 || len(got) != 0 {
			t.Fatal("bind failure changed handshake/exit")
		}
		if level == "Off" {
			if stderr.String() != errRuntime.Error()+"\n" {
				t.Fatal("Off changed CLI error")
			}
		} else if !slices.Equal(names(t, stderr.String()), []string{"platform/error/dependency_unavailable/dependency_failed"}) {
			t.Fatal("configured failure did not emit exactly one terminal event")
		}
	}
	cmd := command("Off", "--invalid", injected)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	rendered, err := cmd.Output()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || len(rendered) != 0 || stderr.String() != errUsage.Error()+"\n" {
		t.Fatal("Off changed safe CLI usage")
	}
}

type stoppedDiagnosticWriter struct {
	beginOnce, finishOnce sync.Once
	began                 chan struct{}
	release               chan struct{}
	finished              chan struct{}
}

func (w *stoppedDiagnosticWriter) Write([]byte) (int, error) {
	w.beginOnce.Do(func() { close(w.began) })
	<-w.release
	w.finishOnce.Do(func() { close(w.finished) })
	return 0, errors.New("internal sink failure")
}

func TestBlockedDiagnosticSinkDoesNotPreventOwnedLocalDrain(t *testing.T) {
	file, _ := writeFixture(t, true, true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stdout := &stdoutCapture{ready: make(chan string, 1)}
	stderr := &stoppedDiagnosticWriter{began: make(chan struct{}), release: make(chan struct{}), finished: make(chan struct{})}
	released := false
	defer func() {
		if !released {
			close(stderr.release)
		}
	}()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, []string{"--fixture", file}, stdout, stderr, func(string) (string, bool) { return "Full", true })
	}()
	select {
	case <-stdout.ready:
	case err := <-done:
		t.Fatalf("host unexpectedly ended: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("blocked sink prevented handshake")
	}
	select {
	case <-stderr.began:
	case <-time.After(2 * time.Second):
		t.Fatal("sink did not start owned write")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(drainBudget + 2*time.Second):
		t.Fatal("blocked sink prevented shutdown")
	}
	select {
	case <-stderr.finished:
		t.Fatal("test did not hold sink blocked through host completion")
	default:
	}
	close(stderr.release)
	released = true
	select {
	case <-stderr.finished:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight test write could not complete after release")
	}
}
