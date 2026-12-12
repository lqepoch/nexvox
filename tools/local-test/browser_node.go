package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

const browserNodeWitness = "Owned loopback host, compiled SDK and page assertions passed under Node; Chromium not run."

func browserNode(ctx context.Context, args []string, stdout io.Writer) error {
	flags := flag.NewFlagSet("local-test browser-node", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	goPath := flags.String("go", "", "")
	node := flags.String("node", "", "")
	tsc := flags.String("tsc", "", "")
	if flags.Parse(args) != nil || flags.NArg() != 0 {
		return errors.New("usage: local-test browser-node --go PATH --node PATH --tsc PATH")
	}
	for _, path := range []string{*goPath, *node, *tsc} {
		if !filepath.IsAbs(path) {
			return errors.New("provide absolute trusted Go, Node and TypeScript paths")
		}
		if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() {
			return errors.New("trusted browser-node tool is unavailable")
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	root, err := os.Getwd()
	if err != nil {
		return errors.New("cannot locate repository root")
	}
	here := filepath.Join(root, "tests", "interop", "browser")
	if info, err := os.Stat(filepath.Join(here, "verify-node.mjs")); err != nil || !info.Mode().IsRegular() {
		return errors.New("run local-test from the repository root")
	}
	work, err := os.MkdirTemp("", "nexvox-browser-node-")
	if err != nil {
		return errors.New("cannot create private browser-node fixture directory")
	}
	defer os.RemoveAll(work)
	if !filepath.IsAbs(work) {
		return errors.New("fixture directory must be absolute")
	}
	cache, err := goCaches(ctx, root, *goPath)
	if err != nil {
		return err
	}
	base := append(systemEnv(), "HOME="+work, "USERPROFILE="+work, "TMPDIR="+work, "TEMP="+work, "TMP="+work)
	goEnv := append(append([]string{}, base...), "GOCACHE="+cache.GOCACHE, "GOMODCACHE="+cache.GOMODCACHE,
		"GOTOOLCHAIN=local", "GOENV=off", "GOWORK=off", "GOPROXY=off", "GOSUMDB=off", "GOVCS=*:off", "GOTELEMETRY=off")
	for _, v := range []struct {
		label, tool, want string
		env, args         []string
	}{
		{"Go", *goPath, "go1.27.5", goEnv, []string{"env", "GOVERSION"}},
		{"Node", *node, "v24.24.0", base, []string{"--version"}},
		{"TypeScript", *node, "Version 5.8.3", base, []string{*tsc, "--version"}},
	} {
		scoped, done := context.WithTimeout(ctx, 8*time.Second)
		got, err := restCommand(scoped, root, v.env, v.label, v.tool, v.args...)
		done()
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
	host, relay, sdk := filepath.Join(work, "nexvox-local"+suffix), filepath.Join(work, "relay"+suffix), filepath.Join(work, "sdk")
	for _, v := range []struct {
		label, tool string
		env, args   []string
	}{
		{"browser relay tests", *goPath, goEnv, []string{"test", "-race", "-mod=readonly", "-count=1", "-timeout=45s", "./tests/interop/browser"}},
		{"formal local host build", *goPath, goEnv, []string{"build", "-trimpath", "-mod=readonly", "-o", host, "./cmd/nexvox-local"}},
		{"owned relay build", *goPath, goEnv, []string{"build", "-trimpath", "-mod=readonly", "-o", relay, "./tests/interop/browser"}},
		{"TypeScript SDK build", *node, base, []string{*tsc, "--project", filepath.Join(root, "sdk", "typescript", "tsconfig.json"), "--outDir", sdk}},
	} {
		if _, err := restCommand(ctx, root, v.env, v.label, v.tool, v.args...); err != nil {
			return err
		}
	}
	relayCmd := exec.Command(relay, "--host", host, "--module", filepath.Join(sdk, "client.mjs"))
	relayCmd.Dir, relayCmd.Env = root, base
	verify := func(ctx context.Context, origin string) error {
		got, err := restCommand(ctx, root, base, "Node page shim", *node, filepath.Join(here, "verify-node.mjs"), origin)
		if err != nil {
			return err
		}
		if got != browserNodeWitness {
			return errors.New("unexpected Node page shim witness")
		}
		return nil
	}
	if err := runBrowserRelay(ctx, relayCmd, verify); err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, browserNodeWitness)
	return err
}

// browserReady captures only the first bounded readiness line from the owned process.
// browserReady 只捕获自有进程的第一行有界就绪信息。
type browserReady struct {
	result   chan string
	line     [64]byte
	n        int
	complete bool
}

func (r *browserReady) Write(p []byte) (int, error) {
	for _, b := range p {
		if r.complete {
			break
		}
		if b == '\n' {
			origin, _ := browserLoopbackOrigin(string(r.line[:r.n]))
			r.result <- origin
			r.complete = true
		} else if r.n == len(r.line) {
			r.result <- ""
			r.complete = true
		} else {
			r.line[r.n] = b
			r.n++
		}
	}
	return len(p), nil
}

func browserLoopbackOrigin(line string) (string, bool) {
	line = strings.TrimSuffix(line, "\r")
	host, ok := strings.CutPrefix(line, "http://")
	addr, err := netip.ParseAddrPort(host)
	if !ok || err != nil || addr.Addr() != netip.AddrFrom4([4]byte{127, 0, 0, 1}) || addr.Port() == 0 || host != addr.String() {
		return "", false
	}
	return line, true
}

func runBrowserRelay(ctx context.Context, cmd *exec.Cmd, verify func(context.Context, string) error) (result error) {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	ready := browserReady{result: make(chan string, 1)}
	cmd.Stdout, cmd.Stderr = &ready, io.Discard
	child, err := startOwned(cmd)
	if err != nil {
		return errors.New("cannot start owned browser-node relay")
	}
	defer func() {
		if !child.stop() {
			result = errors.Join(result, errors.New("cannot stop owned browser-node relay"))
		}
	}()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	var origin string
	select {
	case origin = <-ready.result:
		if origin == "" {
			return errors.New("owned browser-node readiness is not the canonical loopback origin")
		}
	case <-child.done:
		return errors.New("owned browser-node relay exited before readiness")
	case <-timer.C:
		return errors.New("owned browser-node readiness timed out")
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-child.done:
		return errors.New("owned browser-node relay exited before Node verification")
	default:
	}
	running, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- verify(running, origin) }()
	select {
	case <-child.done:
		stop()
		<-done
		return errors.New("owned browser-node relay exited during Node verification")
	case result = <-done:
		if ctx.Err() != nil {
			return ctx.Err()
		}
		select {
		case <-child.done:
			return errors.New("owned browser-node relay exited during Node verification")
		default:
			return result
		}
	}
}
