//go:build linux

package csharp_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const verifiedWitness = "Official C# native Protobuf WebSocket received the exact owned Trade publication; REST and socket roles enforced."
const verifiedWSSWitness = "Official C# native Protobuf WSS received the exact owned HTTPS Trade publication; REST and socket roles enforced."
const rejectedWSSWitness = "Official C# native Protobuf WSS rejected the wrong isolated trust root before application admission."

func TestNativeCSharpTrade(t *testing.T) { runNativeCSharpTrade(t, false) }

func TestNativeCSharpTradeWSS(t *testing.T) { runNativeCSharpTrade(t, true) }

func runNativeCSharpTrade(t *testing.T, useTLS bool) {
	t.Helper()
	work, dotnet := os.Getenv("NEXVOX_CSHARP_INTEROP_WORK"), os.Getenv("NEXVOX_CSHARP_INTEROP_DOTNET")
	if work == "" && dotnet == "" {
		t.Skip("explicit offline C# interop: use tests/interop/csharp/verify.sh")
	}
	if !filepath.IsAbs(work) || !filepath.IsAbs(dotnet) {
		t.Fatal("expected explicit absolute paths from the offline interop runner")
	}
	if fi, err := os.Lstat(work); err != nil || !fi.IsDir() || fi.Mode().Perm() != 0700 {
		t.Fatal("interop work directory must be private")
	}
	localRoot := t.TempDir()
	player, manager := fixtureBearer(t), fixtureBearer(t)
	fixture := map[string]any{
		"syntheticBearer": player, "actor": "probe-player", "tenant": "probe-tenant",
		"world": "probe-world", "channel": "probe-room", "allowSend": true, "allowSubscribe": true,
		"trade": map[string]any{
			"managerBearer": manager, "managerActor": "probe-manager", "publicationsPerMinute": 4,
		},
	}
	fixtureBody, err := json.Marshal(fixture)
	if err != nil {
		t.Fatal("encode the controlled fixture")
	}
	fixtureFile := filepath.Join(localRoot, "fixture.json")
	if err := os.WriteFile(fixtureFile, fixtureBody, 0600); err != nil {
		t.Fatal("write the controlled fixture")
	}
	home := filepath.Join(work, "home")
	runEnv := []string{"PATH=/usr/bin:/bin", "HOME=" + home, "XDG_RUNTIME_DIR=" + filepath.Join(home, "run"),
		"DOTNET_CLI_HOME=" + home, "DOTNET_CLI_TELEMETRY_OPTOUT=1", "DOTNET_NOLOGO=1", "LANG=C"}
	args := []string{"--mode", "local", "--fixture", fixtureFile, "--bind", "127.0.0.1:0"}
	scheme := "http"
	var trust probeTLSFiles
	if useTLS {
		trust = makeProbeTLSFiles(t, localRoot)
		args = append(args, "--tls-cert", trust.cert, "--tls-key", trust.key)
		scheme = "https"
	}
	host := exec.CommandContext(t.Context(), filepath.Join(work, "nexvox"), args...)
	host.Env = runEnv
	stdout, err := host.StdoutPipe()
	if err != nil || host.Start() != nil {
		t.Fatal("start the owned formal NexVox executable")
	}
	// One reader owns stdout until the child exits; errors never include credentials.
	// 单一读取器持有子进程标准输出直到退出；错误始终不含凭据。
	ready, exit := make(chan string, 1), make(chan error, 1)
	go func() {
		r := bufio.NewReader(io.LimitReader(stdout, 1024))
		b, readErr := r.ReadSlice('\n')
		if readErr != nil {
			ready <- ""
		} else {
			ready <- strings.TrimSuffix(string(b), "\n")
		}
		_, _ = io.Copy(io.Discard, stdout)
		exit <- host.Wait()
	}()
	defer func() {
		_ = host.Process.Signal(os.Interrupt)
		select {
		case err := <-exit:
			if err != nil {
				t.Error("owned formal runtime did not shut down cleanly")
			}
		case <-time.After(5 * time.Second):
			_ = host.Process.Kill()
			<-exit
			t.Error("owned formal runtime exceeded its shutdown budget")
		}
	}()
	var addr string
	select {
	case addr = <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("owned formal runtime did not announce its listener")
	}
	ip, err := url.Parse(addr)
	if err != nil || ip.Scheme != scheme || ip.Hostname() != "127.0.0.1" || ip.Port() == "" ||
		ip.User != nil || ip.Path != "" || ip.RawQuery != "" || ip.Fragment != "" {
		t.Fatal("owned formal runtime did not announce literal IPv4 loopback")
	}
	if _, _, err := net.SplitHostPort(ip.Host); err != nil {
		t.Fatal("malformed loopback listener")
	}
	if useTLS {
		runCSharpProbe(t, dotnet, work, addr, "untrusted", trust.otherRoot, "", "", rejectedWSSWitness)
		runCSharpProbe(t, dotnet, work, addr, "trusted", trust.root, player, manager, verifiedWSSWitness)
		return
	}
	runCSharpProbe(t, dotnet, work, addr, "", "", player, manager, verifiedWitness)
}

func runCSharpProbe(t *testing.T, dotnet, work, addr, tlsMode, caPath, player, manager, want string) {
	t.Helper()
	home := t.TempDir()
	private := []string{"run", "config", "data", "cache", "empty-trust"}
	for _, name := range private {
		if err := os.Mkdir(filepath.Join(home, name), 0700); err != nil {
			t.Fatal("create private probe home")
		}
	}
	env := []string{"PATH=/usr/bin:/bin", "HOME=" + home, "XDG_RUNTIME_DIR=" + filepath.Join(home, "run"),
		"XDG_CONFIG_HOME=" + filepath.Join(home, "config"), "XDG_DATA_HOME=" + filepath.Join(home, "data"),
		"XDG_CACHE_HOME=" + filepath.Join(home, "cache"), "DOTNET_CLI_HOME=" + home,
		"DOTNET_CLI_TELEMETRY_OPTOUT=1", "DOTNET_NOLOGO=1", "LANG=C"}
	input := map[string]string{"origin": addr}
	if tlsMode != "" {
		env = append(env, "SSL_CERT_FILE="+caPath, "SSL_CERT_DIR="+filepath.Join(home, "empty-trust"))
		input["tlsMode"], input["caPath"] = tlsMode, caPath
	}
	// The negative TLS probe receives no application credential.
	// TLS 负向探针不接收任何应用凭据。
	if tlsMode != "untrusted" {
		input["player"], input["manager"] = player, manager
	}
	params, err := json.Marshal(input)
	if err != nil {
		t.Fatal("encode C# probe input")
	}
	probeCtx, cancel := context.WithTimeout(t.Context(), 18*time.Second)
	defer cancel()
	probe := exec.CommandContext(probeCtx, dotnet, filepath.Join(work, "probe", "TradeProbe.dll"))
	probe.Dir, probe.Env, probe.Stdin = work, env, bytes.NewReader(params)
	out, err := probe.Output()
	if errors.Is(probeCtx.Err(), context.DeadlineExceeded) {
		t.Fatal("official C# probe exceeded its bounded run time")
	}
	if err != nil {
		t.Fatalf("official C# probe did not complete: %v", err)
	}
	if strings.TrimSpace(string(out)) != want {
		t.Fatal("missing exact C# protocol witness")
	}
	t.Log(want)
}

func fixtureBearer(t *testing.T) string {
	t.Helper()
	var salt [32]byte
	if _, err := rand.Read(salt[:]); err != nil {
		t.Fatal("generate an independent synthetic credential")
	}
	return "nexvox-local-test-" + base64.RawURLEncoding.EncodeToString(salt[:])
}
