package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPortMarkerOnlyFromBoundProvider(t *testing.T) {
	stream := &readyPort{port: make(chan int, 1)}
	for _, data := range []string{strings.Repeat("a", 256), portMarker + "44\n", "other output\n",
		"NEXVOX_DYNAMO_", "LOCAL_PORT=49009\r\n"} {
		_, _ = stream.Write([]byte(data))
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if n, err := awaitPort(ctx, stream.port, make(chan struct{})); err != nil || n != 49009 {
		t.Fatalf("verified marker: %d %v", n, err)
	}
	exited := make(chan struct{})
	close(exited)
	stream = &readyPort{port: make(chan int, 1)}
	_, _ = stream.Write([]byte(portMarker + "49010\n"))
	if _, err := awaitPort(ctx, stream.port, exited); err == nil {
		t.Fatal("stale marker from an exited provider was accepted")
	}
	for _, value := range []string{"0", "65536", "01234", "127.0.0.1:22", "-17", " 22"} {
		stream = &readyPort{port: make(chan int, 1)}
		_, _ = stream.Write([]byte(portMarker + value + "\n"))
		if _, err := awaitPort(ctx, stream.port, make(chan struct{})); err == nil {
			t.Fatalf("invalid marker %q accepted", value)
		}
	}
}

func testTar(t *testing.T, name string, kind byte) string {
	t.Helper()
	var buf bytes.Buffer
	z := gzip.NewWriter(&buf)
	tw := tar.NewWriter(z)
	payload := "stock fixture"
	if kind != tar.TypeReg {
		payload = ""
	}
	if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0755, Size: int64(len(payload)), Typeflag: kind, Linkname: "../outside"}); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(tw, payload); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(tw.Close(), z.Close()); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "input.tar.gz")
	if err := os.WriteFile(file, buf.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestPinnedSnapshotAndNarrowExtraction(t *testing.T) {
	source := testTar(t, "lib/check.jar", tar.TypeReg)
	data, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(data)
	staged := filepath.Join(t.TempDir(), "verified")
	if err := pinnedArchive(t.Context(), source, staged, hex.EncodeToString(digest[:])); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(source, []byte("changed after verification"), 0600); err != nil {
		t.Fatal(err)
	}
	dist := t.TempDir()
	if err := unpack(t.Context(), staged, dist, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dist, "lib", "check.jar")); err != nil {
		t.Fatal(err)
	}
	if err := pinnedArchive(t.Context(), source, filepath.Join(t.TempDir(), "wrong"), hex.EncodeToString(digest[:])); err == nil {
		t.Fatal("different source bytes accepted")
	}
	for _, name := range []string{"../outside", "/outside", "C:/outside", "nested\\item"} {
		if err := unpack(t.Context(), testTar(t, name, tar.TypeReg), t.TempDir(), ""); err == nil {
			t.Fatalf("unsafe fixture member %q accepted", name)
		}
	}
	if err := unpack(t.Context(), testTar(t, "link", tar.TypeSymlink), t.TempDir(), ""); err == nil {
		t.Fatal("fixture symlink accepted")
	}
}

func TestCommandCancellationReapsOwnedChild(t *testing.T) {
	if os.Getenv("NEXVOX_LOCAL_TEST_CHILD") == "1" {
		time.Sleep(time.Minute)
		os.Exit(0)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(self, "-test.run=^TestCommandCancellationReapsOwnedChild$")
	cmd.Env = append(systemEnv(), "NEXVOX_LOCAL_TEST_CHILD=1")
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()
	if err := runOwned(ctx, cmd); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("owned child cancellation: %v", err)
	}
	if cmd.ProcessState == nil || cmd.ProcessState.Success() {
		t.Fatal("owned child was not terminated and reaped")
	}
}

func TestSystemEnvironmentExcludesAmbientCredentials(t *testing.T) {
	for _, key := range []string{"AWS_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "HTTPS_PROXY", "JAVA_TOOL_OPTIONS", "GOFLAGS"} {
		t.Setenv(key, "synthetic-do-not-propagate")
	}
	if strings.Contains(strings.Join(systemEnv(), "\n"), "synthetic-do-not-propagate") {
		t.Fatal("fixture child inherited unapproved ambient variables")
	}
}

func TestDynamoProviderOptionsAreExplicitAndExclusive(t *testing.T) {
	t.Setenv("NEXVOX_DYNAMO_LOCAL_ARCHIVE", "ambient-archive")
	for _, args := range [][]string{
		{"dynamodb", "--emulator-dir="},
		{"dynamodb", "--emulator-dir", "some-dir", "--archive="},
		{"dynamodb", "--emulator-dir", "some-dir", "--valkey-archive="},
		{"dynamodb", "--emulator-dir", "some-dir", "unexpected"},
	} {
		if err := run(t.Context(), args, io.Discard); err == nil {
			t.Fatal("ambiguous provider selection accepted")
		}
	}
}
