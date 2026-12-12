package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestBrowserNodeReadinessLiteralAndBounded(t *testing.T) {
	for _, tc := range []struct{ source, want string }{
		{"http://127.0.0.1:54321\n", "http://127.0.0.1:54321"},
		{"http://127.0.0.1:42\r\n", "http://127.0.0.1:42"},
		{"http://localhost:42\n", ""}, {"http://127.0.0.1:042\n", ""},
		{"http://127.0.0.1:42/\n", ""}, {"http://127.0.0.1:0\n", ""},
		{strings.Repeat("x", 80) + "\nhttp://127.0.0.1:42\n", ""},
	} {
		cursor := browserReady{result: make(chan string, 1)}
		for _, b := range []byte(tc.source) {
			if n, err := cursor.Write([]byte{b}); n != 1 || err != nil {
				t.Fatal("bounded read did not drain")
			}
		}
		select {
		case got := <-cursor.result:
			if got != tc.want {
				t.Fatal("incorrect scope decision")
			}
		default:
			t.Fatal("readiness was not reported")
		}
		if len(cursor.result) != 0 {
			t.Fatal("extra readiness result")
		}
	}
}

func TestBrowserNodeChildFailClosed(t *testing.T) {
	for _, tc := range []struct{ mode, want string }{
		{"early", "owned browser-node relay exited before readiness"},
		{"bad", "owned browser-node readiness is not the canonical loopback origin"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			cmd := browserNodeTestChild(t, tc.mode)
			err := runBrowserRelay(t.Context(), cmd, func(context.Context, string) error {
				t.Error("unready relay reached verifier")
				return nil
			})
			if err == nil || err.Error() != tc.want || cmd.ProcessState == nil {
				t.Fatal("relay startup did not fail closed and reap")
			}
		})
	}
}

func TestBrowserNodeReapsOwnedListenerOnVerifyFailure(t *testing.T) {
	cmd := browserNodeTestChild(t, "listen")
	var addr string
	verifyError := errors.New("synthetic verifier stopped")
	err := runBrowserRelay(t.Context(), cmd, func(_ context.Context, origin string) error {
		addr = strings.TrimPrefix(origin, "http://")
		c, err := net.DialTimeout("tcp4", addr, time.Second)
		if err != nil {
			return errors.New("owned fixture listener not active")
		}
		_ = c.Close()
		return verifyError
	})
	if !errors.Is(err, verifyError) || addr == "" || cmd.ProcessState == nil {
		t.Fatal("owned fixture did not preserve failure and reap")
	}
	c, err := net.DialTimeout("tcp4", addr, 200*time.Millisecond)
	if err == nil {
		_ = c.Close()
		t.Fatal("owned fixture listener survived cleanup")
	}
}

func browserNodeTestChild(t *testing.T, mode string) *exec.Cmd {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal("resolve test executable")
	}
	cmd := exec.Command(exe, "-test.run=^TestBrowserNodeReporterChild$")
	cmd.Env = append(systemEnv(), "NEXVOX_BROWSER_NODE_TEST_MODE="+mode)
	return cmd
}

func TestBrowserNodeReporterChild(t *testing.T) {
	switch os.Getenv("NEXVOX_BROWSER_NODE_TEST_MODE") {
	case "early":
		_, _ = fmt.Fprintln(os.Stderr, "synthetic hidden startup detail")
		os.Exit(2)
	case "bad":
		fmt.Println("https://fixture.invalid:42")
	case "listen":
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			os.Exit(2)
		}
		defer l.Close()
		fmt.Println("http://" + l.Addr().String())
	default:
		return
	}
	time.Sleep(15 * time.Second)
	os.Exit(3)
}
