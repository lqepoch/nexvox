package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestFormalOfflineDeploymentCommandReportsOnlyScope(t *testing.T) {
	var out, diagnostics bytes.Buffer
	calls := 0
	v := func(_ context.Context, candidate, approval, sig string) error {
		calls++
		if candidate != "/candidate" || approval != "/approval" || sig != "/signature" {
			t.Fatal("argument role changed")
		}
		return nil
	}
	if status := verifyDeployment(t.Context(), []string{"/candidate", "/approval", "/signature"}, &out, &diagnostics, v); status != 0 ||
		out.String() != "matches trusted signed approval bytes; production not started\n" || diagnostics.Len() != 0 || calls != 1 {
		t.Fatal("positive command emitted a reusable or incorrect result")
	}
	out.Reset()
	diagnostics.Reset()
	if status := verifyDeployment(t.Context(), []string{"--key", "untrusted"}, &out, &diagnostics, v); status != 2 || out.Len() != 0 || calls != 1 {
		t.Fatal("command accepted an anchor override")
	}
	diagnostics.Reset()
	if status := verifyDeployment(t.Context(), []string{"/candidate", "/approval", "/signature"}, &out, &diagnostics,
		func(context.Context, string, string, string) error {
			return errors.New("untrusted private path or bytes")
		}); status != 1 || out.Len() != 0 ||
		diagnostics.String() != "deployment artifact verification failed\n" {
		t.Fatal("failure disclosed unsafe details")
	}
}

func TestActualFormalCommandWithoutTrustedAnchorFailsClosed(t *testing.T) {
	if _, err := os.Lstat("/etc/nexvox/deployment-trust/anchors.v1.json"); !errors.Is(err, os.ErrNotExist) {
		t.Skip("avoid consulting any managed host trust anchor")
	}
	bin := filepath.Join(t.TempDir(), "nexvox")
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	build := exec.CommandContext(ctx, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("formal build failed: %v\n%s", err, output)
	}
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, bin, "verify-deployment", "/candidate", "/approval", "/signature")
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	var status *exec.ExitError
	if err := cmd.Run(); !errors.As(err, &status) || status.ExitCode() != 1 ||
		stdout.Len() != 0 || stderr.String() != "deployment artifact verification failed\n" {
		t.Fatal("actual command did not deny missing independent anchor")
	}
}
