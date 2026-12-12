package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

const restJSONSum = "aaf127c04cb31c406e5b04a63f1ae89369fccde6d8fa7cdda1ed4f32dfc5de63"
const restReady = "nexvox-rest-ready\n"

type restCapture struct {
	buffer   bytes.Buffer
	overflow bool
}

func (b *restCapture) Len() int       { return b.buffer.Len() }
func (b *restCapture) Bytes() []byte  { return b.buffer.Bytes() }
func (b *restCapture) String() string { return b.buffer.String() }

func (b *restCapture) Write(p []byte) (int, error) {
	n := len(p)
	remaining := 8192 - b.Len()
	if n > remaining {
		b.overflow = true
		p = p[:remaining]
	}
	_, _ = b.buffer.Write(p)
	return n, nil
}

type restHostOutput struct {
	capture restCapture
	ready   chan struct{}
	sent    bool
}

func (b *restHostOutput) Write(p []byte) (int, error) {
	n, err := b.capture.Write(p)
	if !b.sent && bytes.HasPrefix(b.capture.Bytes(), []byte(restReady)) {
		close(b.ready)
		b.sent = true
	}
	return n, err
}

func restMarker(s string) (string, bool) {
	var ok bool
	s, ok = strings.CutSuffix(s, "\n")
	if !ok {
		return "", false
	}
	s = strings.TrimSuffix(s, "\r")
	if len(s) != 12 || !strings.HasPrefix(s, "interop-") {
		return "", false
	}
	for _, c := range s[8:] {
		if c < '0' || c > '9' {
			return "", false
		}
	}
	return s, true
}

func restHeaderVerified(path string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	sum := sha256.New()
	n, err := io.Copy(sum, io.LimitReader(f, (4<<20)+1))
	return err == nil && n <= 4<<20 && hex.EncodeToString(sum.Sum(nil)) == restJSONSum
}

func restTool(key, fallback string) (string, error) {
	name := os.Getenv(key)
	if name == "" {
		name = fallback
	}
	path, err := exec.LookPath(name)
	if err != nil || !filepath.IsAbs(path) {
		return "", errors.New("missing absolute executable for " + key)
	}
	return path, nil
}

func restCommand(ctx context.Context, dir string, env []string, label, tool string, args ...string) (string, error) {
	cmd := exec.Command(tool, args...)
	cmd.Dir, cmd.Env = dir, env
	var out restCapture
	cmd.Stdout, cmd.Stderr = &out, io.Discard
	if err := runOwned(ctx, cmd); err != nil || out.overflow {
		return "", errors.New(label + " failed; captured output withheld")
	}
	return strings.TrimSpace(out.String()), nil
}

func restInterop(ctx context.Context, output io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	root, err := os.Getwd()
	if err != nil {
		return errors.New("cannot locate repository root")
	}
	here := filepath.Join(root, "tests", "interop", "rest")
	if _, err := os.Stat(filepath.Join(here, "host", "main.go")); err != nil {
		return errors.New("run local-test from the repository root")
	}
	work, err := os.MkdirTemp("", "nexvox-rest-")
	if err != nil {
		return errors.New("cannot create private fixture directory")
	}
	defer os.RemoveAll(work)
	if !filepath.IsAbs(work) {
		return errors.New("fixture directory must be absolute")
	}
	goPath, err := restTool("GO", "go")
	if err != nil {
		return err
	}
	node, err := restTool("NODE", "node")
	if err != nil {
		return err
	}
	dotnet, err := restTool("DOTNET", "dotnet")
	if err != nil {
		return err
	}
	cxx, err := restTool("CXX", "c++")
	if err != nil {
		return err
	}
	pkg, err := restTool("PKG_CONFIG", "pkg-config")
	if err != nil {
		return err
	}
	tsc, include := os.Getenv("TSC_JS"), os.Getenv("NLOHMANN_INCLUDE")
	if !filepath.IsAbs(tsc) || !filepath.IsAbs(include) || !restHeaderVerified(filepath.Join(include, "nlohmann", "json.hpp")) {
		return errors.New("provide absolute TSC_JS and checksum-pinned NLOHMANN_INCLUDE")
	}
	goCache, err := goCaches(ctx, root, goPath)
	if err != nil {
		return err
	}
	base := append(systemEnv(), "HOME="+work, "USERPROFILE="+work, "TEMP="+work, "TMP="+work, "TMPDIR="+work)
	goEnv := append(append([]string{}, base...), "GOCACHE="+goCache.GOCACHE, "GOMODCACHE="+goCache.GOMODCACHE, "GOTOOLCHAIN=local", "GOWORK=off", "GOENV=off", "GOPROXY=off", "GOSUMDB=off", "CGO_ENABLED=0")
	dotnetEnv := append(append([]string{}, base...), "DOTNET_CLI_HOME="+work, "DOTNET_CLI_TELEMETRY_OPTOUT=1", "DOTNET_NOLOGO=1", "DOTNET_CLI_WORKLOAD_UPDATE_NOTIFY_DISABLE=true", "NUGET_PACKAGES="+filepath.Join(work, "packages"))
	buildEnv := append(append([]string{}, base...), envEntries("PKG_CONFIG_PATH", "PKG_CONFIG_LIBDIR", "PKG_CONFIG_SYSROOT_DIR")...)
	dotnetDir := filepath.Join(root, "sdk", "csharp")
	for _, v := range []struct {
		label, dir, tool, want string
		env, args              []string
	}{
		{"Go", root, goPath, "go1.27.5", goEnv, []string{"env", "GOVERSION"}},
		{"Node", root, node, "v24.24.0", base, []string{"--version"}},
		{"TypeScript", root, node, "Version 5.8.3", base, []string{tsc, "--version"}},
		{".NET", dotnetDir, dotnet, "10.0.405", dotnetEnv, []string{"--version"}},
	} {
		got, err := restCommand(ctx, v.dir, v.env, v.label, v.tool, v.args...)
		if err != nil {
			return err
		}
		if got != v.want {
			return errors.New(v.label + " version does not match the repository pin")
		}
	}
	suffix := ""
	if runtime.GOOS == "windows" {
		suffix = ".exe"
	}
	host, cpp := filepath.Join(work, "host"+suffix), filepath.Join(work, "cpp-client"+suffix)
	tsOut, csOut := filepath.Join(work, "ts"), filepath.Join(work, "csharp")
	project := filepath.Join(here, "csharp", "NexVox.Rest.Interop.csproj")
	for _, v := range []struct {
		label, dir, tool string
		env, args        []string
	}{
		{"Go interop host build", root, goPath, goEnv, []string{"build", "-mod=readonly", "-o", host, "./tests/interop/rest/host"}},
		{"TypeScript SDK build", root, node, base, []string{tsc, "--project", "sdk/typescript/tsconfig.json", "--outDir", tsOut}},
		{"CSharp offline restore", dotnetDir, dotnet, dotnetEnv, []string{"restore", project, "--disable-build-servers", "-p:NuGetAudit=false", "--configfile", filepath.Join(dotnetDir, "NuGet.Config"), "--artifacts-path", csOut}},
		{"CSharp SDK build", dotnetDir, dotnet, dotnetEnv, []string{"build", project, "--disable-build-servers", "--no-restore", "-p:EnableSourceLink=false", "-c", "Release", "--artifacts-path", csOut}},
		{"libcurl minimum version", root, pkg, buildEnv, []string{"--atleast-version=7.85.0", "libcurl"}},
	} {
		if _, err := restCommand(ctx, v.dir, v.env, v.label, v.tool, v.args...); err != nil {
			return err
		}
	}
	cflags, err := restPkgFlags(ctx, root, buildEnv, pkg, "--cflags")
	if err != nil {
		return err
	}
	libs, err := restPkgFlags(ctx, root, buildEnv, pkg, "--libs")
	if err != nil {
		return err
	}
	args := []string{"-std=c++20", "-Wall", "-Wextra", "-Wpedantic", "-Werror", "-O2", "-Isdk/cpp/include", "-isystem", include}
	args = append(args, cflags...)
	args = append(args, "sdk/cpp/src/rest_client.cpp", filepath.Join(here, "cpp", "main.cpp"))
	args = append(args, libs...)
	args = append(args, "-o", cpp)
	if _, err := restCommand(ctx, root, buildEnv, "C++ SDK build", cxx, args...); err != nil {
		return err
	}
	fixture := filepath.Join(work, "inputs")
	fixtureClients := []*exec.Cmd{
		exec.Command(node, filepath.Join(here, "typescript.mjs"), filepath.Join(tsOut, "client.mjs"), fixture),
		exec.Command(dotnet, filepath.Join(csOut, "bin", "NexVox.Rest.Interop", "release", "NexVox.Rest.Interop.dll"), fixture),
		exec.Command(cpp, fixture),
	}
	for _, cmd := range fixtureClients {
		cmd.Dir, cmd.Env = work, base
	}
	fixtureClients[1].Env = dotnetEnv
	hostCmd := exec.Command(host, fixture)
	hostCmd.Dir, hostCmd.Env = work, base
	return verifyRESTClients(ctx, hostCmd, fixtureClients, output)
}

func restPkgFlags(ctx context.Context, root string, env []string, pkg, mode string) ([]string, error) {
	out, err := restCommand(ctx, root, env, "libcurl configuration", pkg, mode, "libcurl")
	if err != nil {
		return nil, err
	}
	// No shell evaluation. Reject quoting and escaped paths this narrow toolchain does not support.
	// 不执行 shell 展开；拒绝此工具链未支持的引号和转义路径。
	if strings.ContainsAny(out, "\\\"'\r\n") {
		return nil, errors.New("unsupported quoted or multiline pkg-config flags")
	}
	return strings.Fields(out), nil
}

func verifyRESTClients(ctx context.Context, host *exec.Cmd, clients []*exec.Cmd, output io.Writer) (result error) {
	if len(clients) != 3 {
		return errors.New("REST proof requires the three repository SDK clients")
	}
	if ctx.Err() != nil {
		return errors.New("REST interop canceled before starting")
	}
	hostCtx, cancelHost := context.WithTimeout(ctx, 35*time.Second)
	defer cancelHost()
	outputHost := restHostOutput{ready: make(chan struct{})}
	var hostErr restCapture
	host.Stdout, host.Stderr = &outputHost, &hostErr
	control, err := host.StdinPipe()
	if err != nil {
		return errors.New("cannot open private interop control pipe")
	}
	defer control.Close()
	process, err := startOwned(host)
	if err != nil {
		return errors.New("cannot start owned Go interop host")
	}
	defer func() {
		if !process.stop() {
			result = errors.Join(result, errors.New("cannot stop owned interop host"))
		}
	}()
	readyCtx, stopReady := context.WithTimeout(hostCtx, 5*time.Second)
	defer stopReady()
	select {
	case <-outputHost.ready:
		select {
		case <-process.done:
			return errors.New("Go interop host exited during readiness")
		default:
		}
	case <-process.done:
		return errors.New("Go interop host exited before readiness")
	case <-readyCtx.Done():
		return errors.New("Go interop host readiness timed out")
	}
	if hostCtx.Err() != nil {
		return errors.New("Go interop host deadline elapsed")
	}
	clientCtx, cancelClients := context.WithTimeout(hostCtx, 10*time.Second)
	defer cancelClients()
	type execution struct {
		index  int
		marker string
		valid  bool
	}
	results := make(chan execution, len(clients))
	for i, client := range clients {
		go func() {
			var stdout, stderr restCapture
			client.Stdout, client.Stderr = &stdout, &stderr
			if err := runOwned(clientCtx, client); err != nil {
				results <- execution{index: i}
				return
			}
			marker, ok := restMarker(stdout.String())
			results <- execution{i, marker, ok && !stdout.overflow && stderr.Len() == 0 && !stderr.overflow}
		}()
	}
	same := ""
	failed := ""
	labels := []string{"TypeScript", "CSharp", "C++"}
	for range clients {
		entry := <-results
		if !entry.valid || (same != "" && entry.marker != same) {
			if failed == "" {
				failed = labels[entry.index]
			}
			cancelClients()
		} else {
			same = entry.marker
		}
	}
	if failed != "" || same == "" {
		return errors.New(failed + " client failed or produced unexpected output; captured streams withheld")
	}
	if hostCtx.Err() != nil {
		return errors.New("Go interop host deadline elapsed")
	}
	if _, err := io.WriteString(control, "verify "+same+"\n"); err != nil {
		return errors.New("cannot send interop verification command")
	}
	if err := control.Close(); err != nil {
		return errors.New("cannot close interop control pipe")
	}
	select {
	case <-process.done:
	case <-hostCtx.Done():
		return errors.New("Go interop host verification timed out")
	}
	expected := restReady + "One acknowledged Go outbox claim; observed matching Centrifuge WebSocket publication " + same + ".\n"
	if hostCtx.Err() != nil || process.err != nil || outputHost.capture.overflow || outputHost.capture.String() != expected || hostErr.Len() != 0 {
		return errors.New("Go interop host did not verify exact receipt and publication; captured streams withheld")
	}
	_, err = io.WriteString(output, "Node Fetch (TypeScript), .NET HttpClient (C#), and native libcurl (C++) agreed on replay, bounded history pagination, and safe public errors against the actual Go host.\n")
	return err
}
