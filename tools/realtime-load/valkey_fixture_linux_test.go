//go:build linux && amd64

package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

// This is the extracted ELF from the official Valkey 9.2.2 jammy x86_64
// artifact; the published archive SHA256 is recorded in the fixture README.
// 这是官方 Valkey 9.2.2 jammy x86_64 压缩包中的 ELF；README 记录官方包的 SHA256。
const valkeyFixtureSHA = "c05ac34e85d0c580a3b15d15f32f89544d8aa08a51efd757b3c3bccc63c5ab7e"
const valkeyFixtureMaxBytes = 25 * 1024 * 1024

func TestMeasureLocalValkey(t *testing.T) {
	source := os.Getenv("NEXVOX_LOAD_VALKEY_922")
	if source == "" {
		t.Skip("set NEXVOX_LOAD_VALKEY_922 to the pinned official Valkey binary")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	attach := startOwnedLoadValkey(ctx, t, source)
	r, err := measureWithBroker(ctx, profile{connections: 32, rooms: 4, rate: 16, duration: time.Second, parallel: 8}, attach)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(r.Scope, "attached broker") || r.Warmup == nil || r.Warmup.Witnessed != 32 ||
		r.Warmup.Publishes < 4 || r.PublishCallMS == nil || r.PublishCallMS.Samples != 16 ||
		r.SuccessfulPublishes != 16 || r.ExpectedDeliveries != 128 || r.ObservedDeliveries != 128 ||
		r.PeersCompleted != 32 || r.Missing != 0 || r.Duplicate != 0 || r.Foreign != 0 || r.ClientErrors != 0 {
		t.Fatalf("unexpected broker-backed reconciliation: %+v", r)
	}
	t.Logf("official local Valkey 9.2.2: %d witnessed from %d warmup publications in %.3f ms; %d/%d deliveries, publish samples=%d p99=%.3f ms, publish-start callback p99=%.3f ms",
		r.Warmup.Witnessed, r.Warmup.Publishes, r.Warmup.ElapsedMS, r.ObservedDeliveries, r.ExpectedDeliveries,
		r.PublishCallMS.Samples, r.PublishCallMS.P99, r.PublishStartToCallbackMS.P99)
}

func TestValkeyFixtureRejectsUnpinnedProgramAndLargeProfile(t *testing.T) {
	workspace := t.TempDir()
	path := filepath.Join(workspace, "input")
	if err := os.WriteFile(path, []byte("#!/bin/sh\nexit 0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := copyPinnedValkey(workspace, path); err == nil {
		t.Fatal("accepted unpinned executable")
	}
	if _, err := measureWithBroker(t.Context(), profile{connections: 33}, func(*upstream.Node) (func(), error) {
		t.Fatal("out-of-cap profile reached broker attachment")
		return nil, errors.New("unexpected attachment")
	}); err == nil {
		t.Fatal("accepted 33-peer broker profile")
	}
}

func copyPinnedValkey(workspace, source string) (string, error) {
	if !filepath.IsAbs(source) {
		return "", errors.New("fixture binary must have an absolute path")
	}
	initial, err := os.Lstat(source)
	if err != nil || !initial.Mode().IsRegular() || initial.Size() < 1 || initial.Size() > valkeyFixtureMaxBytes {
		return "", errors.New("expected a regular file of bounded size for the fixture binary")
	}
	input, err := os.OpenFile(source, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return "", err
	}
	defer input.Close()
	opened, err := input.Stat()
	if err != nil || !os.SameFile(initial, opened) {
		return "", errors.New("fixture binary changed while opening")
	}
	path := filepath.Join(workspace, "valkey-server")
	target, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0700)
	if err != nil {
		return "", err
	}
	digest := sha256.New()
	size, copyErr := io.Copy(io.MultiWriter(target, digest), io.LimitReader(input, valkeyFixtureMaxBytes+1))
	if err := errors.Join(copyErr, target.Close()); err != nil {
		return "", err
	}
	if size > valkeyFixtureMaxBytes || hex.EncodeToString(digest.Sum(nil)) != valkeyFixtureSHA {
		return "", errors.New("unrecognized fixture binary SHA256")
	}
	return path, nil
}

func startOwnedLoadValkey(ctx context.Context, t *testing.T, source string) adapter.BrokerAttachment {
	t.Helper()
	tmp := t.TempDir()
	bin, err := copyPinnedValkey(tmp, source)
	if err != nil {
		t.Fatal(err)
	}
	reserve, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer reserve.Close()
	address := reserve.Addr().String()
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	var nonce [24]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	password := hex.EncodeToString(nonce[:])
	config := "bind 127.0.0.1\nprotected-mode yes\nport " + port + "\nrequirepass " + password +
		"\nsave \"\"\nappendonly no\ndaemonize no\n"
	if err = os.WriteFile(filepath.Join(tmp, "valkey.conf"), []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, bin, "valkey.conf")
	cmd.Dir = tmp
	cmd.Env = []string{"PATH=/usr/bin:/bin", "LANG=C"}
	cmd.WaitDelay = time.Second
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = reserve.Close(); err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(out)
		for scanner.Scan() {
			if strings.Contains(scanner.Text(), "Ready to accept connections") {
				select {
				case ready <- struct{}{}:
				default:
				}
			}
		}
		done <- errors.Join(scanner.Err(), cmd.Wait())
	}()
	reaped := false
	t.Cleanup(func() {
		if reaped {
			return
		}
		_ = cmd.Process.Kill()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("owned Valkey fixture did not exit")
		}
	})
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	select {
	case <-ready:
	case err := <-done:
		reaped = true
		t.Fatal(fmt.Errorf("owned Valkey exited before readiness: %v", err))
	case <-deadline.C:
		t.Fatal("owned Valkey did not report readiness")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return adapter.WithValkey(valkey.Config{
		Mode: valkey.Standalone, Namespace: "realtime-load-local", Endpoints: []string{address},
		AllowInsecureLoopback: true, ConnectTimeout: 500 * time.Millisecond, IOTimeout: 500 * time.Millisecond,
		AuthCredentials: func(upstream.RedisAuthCredentialsContext) (upstream.RedisAuthCredentials, error) {
			return upstream.RedisAuthCredentials{Username: "default", Password: password}, nil
		},
	})
}
