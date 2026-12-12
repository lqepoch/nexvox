package preflight

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestDeploymentDescriptorGuards(t *testing.T) {
	work := t.TempDir()
	write := func(name string, data []byte, mode os.FileMode) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(work, name), data, mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(filepath.Join(work, name), mode); err != nil {
			t.Fatal(err)
		}
	}
	write("good", []byte("approved local fixture"), 0600)
	write("writable", []byte("fixture"), 0620)
	write("large", make([]byte, 129), 0600)
	if err := os.Symlink("good", filepath.Join(work, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(work, "subdir"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(work, "fifo"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	read := func(name string, expectedOwner uint32) (deploymentFile, error) {
		t.Helper()
		fd, err := syscall.Open(work, deploymentDirectoryFlags, 0)
		if err != nil {
			t.Fatal(err)
		}
		return readDeploymentBeneath(ctx, fd, []string{name}, 128, func(uid uint32) bool { return uid == expectedOwner })
	}
	owner := uint32(os.Geteuid())
	if got, err := read("good", owner); err != nil || string(got.bytes) != "approved local fixture" {
		t.Fatal("regular owned input failed", err)
	}
	for _, bad := range []string{"writable", "large", "link", "subdir", "fifo", "../good"} {
		if got, err := read(bad, owner); err == nil || got.bytes != nil {
			t.Fatalf("unsafe fixture artifact admitted: %s", bad)
		}
	}
	if _, err := read("good", owner+1); err == nil {
		t.Fatal("wrong owner accepted")
	}
}

func TestDeploymentRejectsUnverifiedDescriptorRegistry(t *testing.T) {
	work := t.TempDir()
	if err := os.WriteFile(filepath.Join(work, "candidate"), []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	pinned, err := syscall.Open(filepath.Join(work, "candidate"), deploymentOPath|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(pinned)
	var info syscall.Stat_t
	if err := syscall.Fstat(pinned, &info); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for _, path := range []string{work, filepath.Join(work, "missing")} {
		if got, err := readDeploymentPinned(ctx, pinned, info, 128, path); err == nil || got.bytes != nil {
			t.Fatal("unverified kernel descriptor registry was used")
		}
	}
}
