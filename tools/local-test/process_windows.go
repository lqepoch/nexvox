package main

import (
	"errors"
	"os/exec"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

type childGroup struct{ job windows.Handle }

func launchGroup(cmd *exec.Cmd) (childGroup, error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return childGroup{}, err
	}
	group := childGroup{job: job}
	limits := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{}
	limits.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	if _, err := windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits))); err != nil {
		group.close()
		return childGroup{}, err
	}
	// Enroll the still-suspended child before it can create any descendants.
	// 在子进程仍暂停时加入作业，防止它提前创建后代。
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.CREATE_SUSPENDED}
	if err := cmd.Start(); err != nil {
		group.close()
		return childGroup{}, err
	}
	var assigned error
	if err := cmd.Process.WithHandle(func(handle uintptr) {
		assigned = windows.AssignProcessToJobObject(job, windows.Handle(handle))
	}); err != nil {
		assigned = err
	}
	if assigned == nil {
		assigned = resumeChild(uint32(cmd.Process.Pid))
	}
	if assigned != nil {
		_ = cmd.Process.Kill()
		group.close()
		_ = cmd.Wait()
		return childGroup{}, assigned
	}
	return group, nil
}

func resumeChild(pid uint32) error {
	snapshot, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPTHREAD, 0)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(snapshot)
	entry := windows.ThreadEntry32{Size: uint32(unsafe.Sizeof(windows.ThreadEntry32{}))}
	if err := windows.Thread32First(snapshot, &entry); err != nil {
		return err
	}
	var primary uint32
	for {
		if entry.OwnerProcessID == pid {
			if primary != 0 {
				return errors.New("unexpected suspended process thread count")
			}
			primary = entry.ThreadID
		}
		entry.Size = uint32(unsafe.Sizeof(entry))
		if err := windows.Thread32Next(snapshot, &entry); err != nil {
			if !errors.Is(err, windows.ERROR_NO_MORE_FILES) {
				return err
			}
			break
		}
	}
	if primary == 0 {
		return errors.New("missing suspended process thread")
	}
	thread, err := windows.OpenThread(windows.THREAD_SUSPEND_RESUME, false, primary)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(thread)
	prev, err := windows.ResumeThread(thread)
	if err != nil {
		return err
	}
	if prev != 1 {
		return errors.New("unexpected previous suspend count")
	}
	return nil
}

func (g childGroup) terminate() { g.kill() }
func (g childGroup) kill()      { _ = windows.TerminateJobObject(g.job, 1) }
func (g childGroup) close()     { _ = windows.CloseHandle(g.job) }
