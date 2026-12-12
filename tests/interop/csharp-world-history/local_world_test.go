//go:build linux

package csharpworldhistory_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestPinnedCSharpLocalWorldHistory(t *testing.T) {
	dotnet, assembly := os.Getenv("NEXVOX_LOCAL_WORLD_DOTNET"), os.Getenv("NEXVOX_LOCAL_WORLD_ASSEMBLY")
	if dotnet == "" && assembly == "" {
		t.Skip("use the opt-in pinned local .NET runner")
	}
	if !filepath.IsAbs(dotnet) || !filepath.IsAbs(assembly) {
		t.Fatal("expected absolute reviewed runner inputs")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "nexvox")
	build, stopBuild := context.WithTimeout(t.Context(), 45*time.Second)
	out, err := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox").CombinedOutput()
	stopBuild()
	if err != nil {
		t.Fatalf("build formal binary: %v\n%s", err, out)
	}
	credential := func() string {
		t.Helper()
		var entropy [32]byte
		if _, err := rand.Read(entropy[:]); err != nil {
			t.Fatal("generate owned synthetic fixture credential")
		}
		return "nexvox-local-test-" + base64.RawURLEncoding.EncodeToString(entropy[:])
	}
	publisher, viewer := credential(), credential()
	doc := map[string]any{"syntheticBearer": publisher, "actor": "publisher", "tenant": "owned", "world": "world", "channel": "channel",
		"allowSend": true, "allowSubscribe": false, "allowWorldHistory": true, "allowWorldBookmark": true, "allowWorldHistoryEdit": true,
		"worldHistoryViewer": map[string]string{"bearer": viewer, "actor": "viewer"}}
	fixture := filepath.Join(dir, "fixture.json")
	raw, err := json.Marshal(doc)
	if err != nil || os.WriteFile(fixture, raw, 0600) != nil {
		t.Fatal("write owned fixture")
	}
	env := []string{"HOME=" + dir, "PATH=/usr/bin:/bin", "LANG=C", "DOTNET_CLI_TELEMETRY_OPTOUT=1", "DOTNET_NOLOGO=1", "DOTNET_CLI_HOME=" + dir}
	host := exec.CommandContext(t.Context(), bin, "--mode", "local", "--fixture", fixture, "--bind", "127.0.0.1:0")
	host.Env = env
	stdout, err := host.StdoutPipe()
	if err != nil || host.Start() != nil {
		t.Fatal("start owned literal loopback host")
	}
	ready, done := make(chan string, 1), make(chan error, 1)
	go func() {
		r := bufio.NewReader(io.LimitReader(stdout, 1024))
		line, err := r.ReadSlice('\n')
		if err != nil {
			ready <- ""
		} else {
			ready <- strings.TrimSuffix(string(line), "\n")
		}
		_, _ = io.Copy(io.Discard, stdout)
		done <- host.Wait()
	}()
	defer func() {
		_ = host.Process.Signal(os.Interrupt)
		select {
		case err := <-done:
			if err != nil {
				t.Error("owned host did not drain successfully")
			}
		case <-time.After(4 * time.Second):
			_ = host.Process.Kill()
			<-done
			t.Error("owned host exceeded stop budget")
		}
	}()
	var origin string
	select {
	case origin = <-ready:
	case <-time.After(4 * time.Second):
		t.Fatal("loopback readiness timed out")
	}
	rawAddr, ok := strings.CutPrefix(origin, "http://")
	addr, err := netip.ParseAddrPort(rawAddr)
	if !ok || err != nil || addr.Addr() != netip.MustParseAddr("127.0.0.1") || addr.Port() == 0 || addr.String() != rawAddr {
		t.Fatal("unexpected literal loopback readiness")
	}
	params, err := json.Marshal(map[string]string{"origin": origin, "publisher": publisher, "viewer": viewer})
	if err != nil {
		t.Fatal("encode test-only probe input")
	}
	probeCtx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	probe := exec.CommandContext(probeCtx, dotnet, assembly)
	probe.Env, probe.Stdin = env, bytes.NewReader(params)
	actual, err := probe.Output()
	if err != nil || string(actual) != "Pinned .NET local World bookmark, summary, and correction match the actual isolated roles.\n" {
		t.Fatalf("pinned managed proof did not complete: %v", err)
	}
}
