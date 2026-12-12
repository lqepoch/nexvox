//go:build linux || darwin

package main

import (
	"os/exec"
	"syscall"
)

type childGroup struct{ pid int }

func launchGroup(cmd *exec.Cmd) (childGroup, error) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return childGroup{}, err
	}
	return childGroup{pid: cmd.Process.Pid}, nil
}

func (g childGroup) terminate() { _ = syscall.Kill(-g.pid, syscall.SIGTERM) }
func (g childGroup) kill()      { _ = syscall.Kill(-g.pid, syscall.SIGKILL) }
func (g childGroup) close()     {}
