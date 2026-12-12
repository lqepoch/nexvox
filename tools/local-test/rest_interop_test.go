package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestRESTMarker(t *testing.T) {
	for _, s := range []string{"interop-0123\n", "interop-0123\r\n"} {
		if got, ok := restMarker(s); !ok || got != "interop-0123" {
			t.Fatal("valid marker did not decode")
		}
	}
	for _, s := range []string{"interop-0123", "interop-0123\n\n", " interop-0123\n", "interop-0123\r\r\n", "interop-１２３４\n", "interop-12345\n"} {
		if _, ok := restMarker(s); ok {
			t.Fatal("invalid marker accepted")
		}
	}
}

func TestRESTReadinessAndCapture(t *testing.T) {
	out := restHostOutput{ready: make(chan struct{})}
	_, _ = out.Write([]byte(restReady[:4]))
	select {
	case <-out.ready:
		t.Fatal("incomplete marker signaled readiness")
	default:
	}
	_, _ = out.Write([]byte(restReady[4:]))
	select {
	case <-out.ready:
	default:
		t.Fatal("complete marker did not signal readiness")
	}
	payload := strings.Repeat("x", 10000)
	n, err := io.Copy(&out.capture, readerWithoutWriteTo{strings.NewReader(payload)})
	if err != nil || n != int64(len(payload)) || !out.capture.overflow || out.capture.Len() != 8192 {
		t.Fatal("capture not bounded")
	}
}

// Keep generic copy from bypassing the cap through a promoted Buffer.ReadFrom.
// 防止通用复制通过提升的 Buffer.ReadFrom 绕过容量限制。
type readerWithoutWriteTo struct{ io.Reader }

func TestRESTFixtureEarlyExitWithholdsChildOutput(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	host := exec.Command(exe, "-test.run=^TestRESTFailingHostChild$")
	host.Env = append(systemEnv(), "NEXVOX_REST_FAIL_TEST_CHILD=1")
	// Nil client slots must never be reached when the host exits before readiness.
	// 宿主在就绪前退出时，不得访问空客户端槽位。
	var out bytes.Buffer
	err = verifyRESTClients(t.Context(), host, make([]*exec.Cmd, 3), &out)
	if err == nil || err.Error() != "Go interop host exited before readiness" || out.Len() != 0 {
		t.Fatal("unexpected early-exit result")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := verifyRESTClients(ctx, nil, make([]*exec.Cmd, 3), &out); err == nil {
		t.Fatal("canceled run started")
	}
}

func TestRESTFailingHostChild(t *testing.T) {
	if os.Getenv("NEXVOX_REST_FAIL_TEST_CHILD") != "1" {
		return
	}
	_, _ = os.Stderr.WriteString("synthetic hidden diagnostic\n")
	os.Exit(2)
}
