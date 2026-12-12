//go:build linux || darwin

package devhost

import (
	"os"
	"syscall"
)

func ownerOnly(info os.FileInfo) bool {
	mode := info.Mode()
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && int(stat.Uid) == os.Geteuid() && mode.IsRegular() &&
		(mode.Perm() == 0600 || mode.Perm() == 0400)
}

func openFixture(path string) (*os.File, error) {
	// No-follow and nonblocking prevent a raced symlink/FIFO substitution from opening or stalling this call.
	// 禁止跟随链接并使用非阻塞打开，避免并发替换为链接或 FIFO 后被打开或卡住。
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), path)
	if file == nil {
		_ = syscall.Close(fd)
		return nil, errFixture
	}
	return file, nil
}
