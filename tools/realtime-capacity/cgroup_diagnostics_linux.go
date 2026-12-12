//go:build linux

package main

import (
	"slices"
	"strings"
)

const cgroupMount = "/sys/fs/cgroup"

type cgroupV2Diagnostics struct {
	Topology                string
	MissingAtVisibleRoot    []string `json:",omitempty"`
	MissingBelowVisibleRoot []string `json:",omitempty"`
}

// noteAbsent groups only fixed controller files, without revealing cgroup paths.
// noteAbsent 仅按固定控制器文件归类，不暴露控制组路径。
func (d *cgroupV2Diagnostics) noteAbsent(dir, file string) {
	switch file {
	case "memory.max", "memory.current", "cpu.max", "pids.max", "pids.current":
	default:
		return
	}
	dst := &d.MissingBelowVisibleRoot
	if dir == cgroupMount {
		dst = &d.MissingAtVisibleRoot
	}
	if !slices.Contains(*dst, file) {
		*dst = append(*dst, file)
	}
}

// controllerFields discards even parseable bytes from an unsuccessful read.
// controllerFields 会丢弃失败读取所返回的所有字节，即使这些字节可以解析。
func controllerFields(raw string, ok bool) []string {
	if !ok {
		return nil
	}
	return strings.Fields(raw)
}
