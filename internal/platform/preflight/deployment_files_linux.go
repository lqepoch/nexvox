package preflight

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

const maxDeploymentPath = 1024

func systemDeploymentReader(ctx context.Context, path string, limit int, anchor bool) (deploymentFile, error) {
	uid := os.Geteuid()
	if uid == 0 || (anchor && path != trustRootPath) {
		return deploymentFile{}, ErrDeploymentVerification
	}
	owners := func(got uint32) bool { return got == 0 || (!anchor && got == uint32(uid)) }
	return readDeploymentRegular(ctx, path, limit, owners)
}

func systemGatewayKeyReader(ctx context.Context, path string, limit int) (deploymentFile, error) {
	uid := os.Geteuid()
	if uid == 0 {
		return deploymentFile{}, ErrDeploymentVerification
	}
	return readDeploymentRegular(ctx, path, limit, func(got uint32) bool { return got == uint32(uid) }, 0077)
}

func readDeploymentRegular(ctx context.Context, path string, limit int, allowedOwner func(uint32) bool, masks ...uint32) (deploymentFile, error) {
	if path == "/" || !filepath.IsAbs(path) || filepath.Clean(path) != path || len(path) > maxDeploymentPath ||
		limit < 1 || limit > maxCandidateBytes || !deploymentLookupCurrent(ctx) {
		return deploymentFile{}, ErrDeploymentVerification
	}
	dir, err := syscall.Open("/", deploymentDirectoryFlags, 0)
	if err != nil {
		return deploymentFile{}, ErrDeploymentVerification
	}
	return readDeploymentBeneath(ctx, dir, strings.Split(path[1:], "/"), limit, allowedOwner, masks...)
}

const deploymentDirectoryFlags = syscall.O_RDONLY | syscall.O_DIRECTORY | syscall.O_NOFOLLOW | syscall.O_CLOEXEC

// Linux UAPI values: O_PATH obtains an inert reference, and PROC_SUPER_MAGIC identifies kernel procfs.
// Linux UAPI 常量：O_PATH 获取惰性引用，PROC_SUPER_MAGIC 标识内核 procfs。
const deploymentOPath = 0x200000
const deploymentProcFS = 0x9fa0

func readDeploymentBeneath(ctx context.Context, dir int, dirs []string, limit int, allowedOwner func(uint32) bool, masks ...uint32) (deploymentFile, error) {
	defer func() { _ = syscall.Close(dir) }()
	for i, name := range dirs {
		// Every next lookup is descriptor-relative to a verified directory.
		// 每次后续查询都相对于已核验目录描述符。
		if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') ||
			!deploymentLookupCurrent(ctx) || !trustedDeploymentFD(dir, syscall.S_IFDIR, allowedOwner) {
			return deploymentFile{}, ErrDeploymentVerification
		}
		if i == len(dirs)-1 {
			fd, err := syscall.Openat(dir, name, deploymentOPath|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
			if err != nil {
				return deploymentFile{}, ErrDeploymentVerification
			}
			return readDeploymentFD(ctx, fd, limit, allowedOwner, masks...)
		}
		next, err := syscall.Openat(dir, name, deploymentDirectoryFlags, 0)
		if err != nil {
			return deploymentFile{}, ErrDeploymentVerification
		}
		_ = syscall.Close(dir)
		dir = next
	}
	return deploymentFile{}, ErrDeploymentVerification
}

func trustedDeploymentFD(fd int, kind uint32, allowedOwner func(uint32) bool) bool {
	var info syscall.Stat_t
	return syscall.Fstat(fd, &info) == nil && allowedOwner(info.Uid) && info.Mode&syscall.S_IFMT == kind && info.Mode&0022 == 0
}

func readDeploymentFD(ctx context.Context, pinned, limit int, allowedOwner func(uint32) bool, masks ...uint32) (deploymentFile, error) {
	defer syscall.Close(pinned)
	var before syscall.Stat_t
	if !deploymentLookupCurrent(ctx) || syscall.Fstat(pinned, &before) != nil || before.Mode&syscall.S_IFMT != syscall.S_IFREG ||
		before.Mode&0022 != 0 || !allowedOwner(before.Uid) || before.Size < 1 || before.Size > int64(limit) || before.Nlink != 1 {
		return deploymentFile{}, ErrDeploymentVerification
	}
	for _, mask := range masks {
		if before.Mode&mask != 0 {
			return deploymentFile{}, ErrDeploymentVerification
		}
	}
	return readDeploymentPinned(ctx, pinned, before, limit, "/proc/self/fd")
}

func readDeploymentPinned(ctx context.Context, pinned int, before syscall.Stat_t, limit int, procPath string) (deploymentFile, error) {
	proc, err := syscall.Open(procPath, deploymentDirectoryFlags, 0)
	if err != nil {
		return deploymentFile{}, ErrDeploymentVerification
	}
	defer syscall.Close(proc)
	var fs syscall.Statfs_t
	if !deploymentLookupCurrent(ctx) || syscall.Fstatfs(proc, &fs) != nil || fs.Type != deploymentProcFS ||
		!trustedDeploymentFD(proc, syscall.S_IFDIR, func(uid uint32) bool { return uid == uint32(os.Geteuid()) }) {
		return deploymentFile{}, ErrDeploymentVerification
	}
	// Follow only the real kernel fd link while retaining the original inert descriptor.
	// 仅跟随真实内核文件描述符链接，同时保留原始惰性描述符。
	fd, err := syscall.Openat(proc, strconv.Itoa(pinned), syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NONBLOCK, 0)
	if err != nil {
		return deploymentFile{}, ErrDeploymentVerification
	}
	file := os.NewFile(uintptr(fd), "deployment-artifact")
	defer file.Close()
	var after syscall.Stat_t
	if syscall.Fstat(fd, &after) != nil || !sameDeploymentInode(before, after) || !deploymentLookupCurrent(ctx) {
		return deploymentFile{}, ErrDeploymentVerification
	}
	raw, err := io.ReadAll(io.LimitReader(file, int64(limit)+1))
	if err != nil || int64(len(raw)) != before.Size || !deploymentLookupCurrent(ctx) || syscall.Fstat(fd, &after) != nil ||
		!sameDeploymentInode(before, after) {
		return deploymentFile{}, ErrDeploymentVerification
	}
	return deploymentFile{raw, uint64(before.Dev), before.Ino}, nil
}

// Reading may update atime; ownership, mode, identity and content times must not move.
// 读取可能更新访问时间；所有权、权限、身份及内容时间不得变化。
func sameDeploymentInode(a, b syscall.Stat_t) bool {
	return a.Dev == b.Dev && a.Ino == b.Ino && a.Mode == b.Mode && a.Uid == b.Uid &&
		a.Gid == b.Gid && a.Size == b.Size && a.Nlink == b.Nlink && a.Mtim == b.Mtim && a.Ctim == b.Ctim
}
