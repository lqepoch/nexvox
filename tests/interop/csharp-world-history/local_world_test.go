//go:build linux

package csharpworldhistory_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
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
	dotnet, requested := os.LookupEnv("NEXVOX_LOCAL_WORLD_DOTNET")
	if !requested {
		t.Skip("set NEXVOX_LOCAL_WORLD_DOTNET to an explicit verified .NET 10.0.405 executable")
	}
	repo, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal("resolve owned repository")
	}
	dir := t.TempDir()
	dotnet, assembly, dotnetEnv, err := buildWorldProbe(t.Context(), repo, dir, dotnet)
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, "nexvox")
	buildEnv, err := worldGoBuildEnv(dir)
	if err != nil {
		t.Fatal(err)
	}
	build, stopBuild := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "./cmd/nexvox")
	cmd.Dir, cmd.Env, cmd.WaitDelay = repo, buildEnv, 2*time.Second
	err = cmd.Run()
	stopBuild()
	if err != nil {
		t.Fatal("build formal binary failed")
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
	host := exec.CommandContext(t.Context(), bin, "--mode", "local", "--fixture", fixture, "--bind", "127.0.0.1:0")
	host.Env = worldTestEnv(dir)
	host.WaitDelay = 2 * time.Second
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
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Error("owned host was not reaped")
			}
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
	probe.Env, probe.Stdin, probe.WaitDelay = dotnetEnv, bytes.NewReader(params), 2*time.Second
	actual, err := probe.Output()
	if err != nil || string(actual) != "Pinned .NET local World bookmark, summary, and correction match the actual isolated roles.\n" {
		t.Fatalf("pinned managed proof did not complete: %v", err)
	}
}

// worldTestEnv forwards owned paths only, not credentials or proxy settings.
// worldTestEnv 仅转发受控路径，不转发凭据或代理设置。
func worldTestEnv(dir string) []string {
	return []string{"PATH=/usr/bin:/bin", "HOME=" + dir, "TMPDIR=" + dir, "LANG=C"}
}

func worldGoBuildEnv(dir string) ([]string, error) {
	mod := os.Getenv("GOMODCACHE")
	if mod == "" {
		path := filepath.SplitList(os.Getenv("GOPATH"))
		if len(path) > 0 {
			mod = filepath.Join(path[0], "pkg", "mod")
		} else {
			home, err := os.UserHomeDir()
			if err != nil {
				return nil, errors.New("provide an owned Go module cache")
			}
			mod = filepath.Join(home, "go", "pkg", "mod")
		}
	}
	cache := os.Getenv("GOCACHE")
	if cache == "" {
		home, err := os.UserCacheDir()
		if err != nil {
			return nil, errors.New("provide an owned Go build cache")
		}
		cache = filepath.Join(home, "go-build")
	}
	if !filepath.IsAbs(mod) || !filepath.IsAbs(cache) {
		return nil, errors.New("Go cache paths must be absolute")
	}
	return append(worldTestEnv(dir), "GOMODCACHE="+mod, "GOCACHE="+cache, "GOPATH="+filepath.Join(dir, "gopath"),
		"GOENV=off", "GOWORK=off", "GOTOOLCHAIN=local", "GOPROXY=off", "GOSUMDB=off", "GOVCS=*:off", "GOTELEMETRY=off"), nil
}

func buildWorldProbe(parent context.Context, repo, dir, dotnet string) (string, string, []string, error) {
	invalid := errors.New("provide an absolute verified .NET 10.0.405 executable")
	if !filepath.IsAbs(dotnet) {
		return "", "", nil, invalid
	}
	dotnet, err := filepath.EvalSymlinks(dotnet)
	if err != nil {
		return "", "", nil, invalid
	}
	info, err := os.Stat(dotnet)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
		return "", "", nil, invalid
	}
	env := append(worldTestEnv(dir), "DOTNET_ROOT="+filepath.Dir(dotnet), "DOTNET_CLI_HOME="+dir,
		"DOTNET_CLI_TELEMETRY_OPTOUT=1", "DOTNET_NOLOGO=1", "DOTNET_CLI_WORKLOAD_UPDATE_NOTIFY_DISABLE=true",
		"NUGET_PACKAGES="+filepath.Join(dir, "packages"), "MSBUILDDISABLENODEREUSE=1")
	sdk := filepath.Join(repo, "sdk", "csharp")
	command := func(ctx context.Context, args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, dotnet, args...)
		cmd.Dir, cmd.Env, cmd.WaitDelay = sdk, env, 2*time.Second
		return cmd
	}
	version, cancel := context.WithTimeout(parent, 5*time.Second)
	out, err := command(version, "--version").Output()
	cancel()
	if err != nil || strings.TrimSpace(string(out)) != "10.0.405" {
		return "", "", nil, errors.New("require exact .NET SDK 10.0.405")
	}
	project := filepath.Join(repo, "tests", "interop", "csharp-world-history", "probe", "NexVox.LocalWorldProbe.csproj")
	artifacts := filepath.Join(dir, "out")
	stage, done := context.WithTimeout(parent, 30*time.Second)
	err = command(stage, "restore", project, "--configfile", filepath.Join(sdk, "NuGet.Config"), "--artifacts-path", artifacts, "--disable-build-servers", "-p:NuGetAudit=false").Run()
	done()
	if err != nil {
		return "", "", nil, errors.New("offline .NET probe restore failed")
	}
	stage, done = context.WithTimeout(parent, 30*time.Second)
	err = command(stage, "build", project, "--no-restore", "--disable-build-servers", "-p:EnableSourceLink=false", "-c", "Release", "--artifacts-path", artifacts).Run()
	done()
	if err != nil {
		return "", "", nil, errors.New("offline .NET probe build failed")
	}
	assembly := filepath.Join(artifacts, "bin", "NexVox.LocalWorldProbe", "release", "NexVox.LocalWorldProbe.dll")
	info, err = os.Stat(assembly)
	if err != nil || !info.Mode().IsRegular() {
		return "", "", nil, errors.New("owned probe assembly unavailable")
	}
	return dotnet, assembly, env, nil
}
