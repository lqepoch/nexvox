//go:build linux || darwin

package main

import (
	"fmt"
	"syscall"
)

// checkDescriptors budgets one FD per connection side plus a fixed process reserve.
// checkDescriptors 为每个连接端预算一个文件描述符，并保留固定进程余量。
func checkDescriptors(peers int) (uint64, error) {
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		return 0, err
	}
	const reserve = 256
	if needed := uint64(2*peers + reserve); limit.Cur < needed {
		return limit.Cur, fmt.Errorf("profile needs at least %d open descriptors (soft limit %d)", needed, limit.Cur)
	}
	return limit.Cur, nil
}
