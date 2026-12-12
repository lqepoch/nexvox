//go:build linux || darwin

package devhost

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/platform/localops"
)

func TestActualNexVoxFixtureRoleErrorsPrecedeBind(t *testing.T) {
	t.Setenv(logLevelEnv, "Off")
	binary := filepath.Join(t.TempDir(), "nexvox")
	build, cancelBuild := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"),
		"build", "-mod=readonly", "-o", binary, "../../../cmd/nexvox")
	out, err := cmd.CombinedOutput()
	cancelBuild()
	if err != nil {
		t.Fatalf("build formal executable: %v\n%s", err, out)
	}
	valid := fixtureWithAllRoles(t)
	if valid.System == nil || valid.Map == nil || valid.System.WriterBearer == valid.Bearer ||
		valid.System.WriterID == valid.Map.ServerID {
		t.Fatal("invalid base for independent fixture role mutations")
	}
	file := func(f fixtureJSON) string {
		t.Helper()
		data, err := json.Marshal(f)
		path := filepath.Join(t.TempDir(), "fixture.json")
		if err != nil || os.WriteFile(path, data, 0600) != nil {
			t.Fatal("write private role startup fixture")
		}
		return path
	}
	base := file(valid)
	// Keep the literal bind occupied by this test during both controls.
	// 在两种对照情形中始终由本测试占用字面回环监听地址。
	occupied, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal("reserve owned loopback port for startup ordering")
	}
	defer occupied.Close()
	bind := occupied.Addr().String()
	expectExit := func(t *testing.T, name, path, fixed string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, binary, "--mode", "local", "--fixture", path, "--bind", bind)
		cmd.Env = []string{logLevelEnv + "=Off"}
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err := cmd.Run()
		var exit *exec.ExitError
		if ctx.Err() != nil || !errors.As(err, &exit) || exit.ExitCode() != 1 ||
			stdout.Len() != 0 || stderr.String() != fixed+"\n" {
			// Never include stderr/stdout; a redaction regression could expose fixture data.
			// 不输出标准错误或标准输出，避免脱敏回归泄露测试数据。
			t.Fatalf("%s did not produce its fixed startup rejection and no readiness", name)
		}
	}
	expectExit(t, "valid roles and occupied listener", base, "local development host stopped unexpectedly")
	for _, tc := range []struct {
		name   string
		change func(*systemFixtureJSON)
	}{
		{"bearer_only", func(x *systemFixtureJSON) { x.WriterBearer = valid.Bearer }},
		{"principal_only", func(x *systemFixtureJSON) { x.WriterID = valid.Map.ServerID }},
	} {
		if !t.Run(tc.name, func(t *testing.T) {
			changed := valid
			system := *valid.System
			changed.System = &system
			tc.change(changed.System)
			expectExit(t, tc.name, file(changed), "invalid owner-only synthetic fixture")
		}) {
			t.FailNow()
		}
	}

	// Use the identical valid file on a fresh listener, independently of log output.
	// 使用同一份有效文件在新监听地址启动，不依赖日志确认就绪。
	origin, stop := liveLocalCommand(t, binary, base)
	defer stop()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	client := &http.Client{Transport: &http.Transport{},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+localops.ReadyPath, nil)
	if err != nil {
		t.Fatal("create exact owned readiness request")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal("valid roles did not reach real formal readiness")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("valid roles returned readiness status %d", resp.StatusCode)
	}
}
