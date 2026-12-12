package main

import (
	"context"
	"errors"
	"os/exec"
	"time"
)

type ownedProcess struct {
	group childGroup
	done  chan struct{}
	err   error
}

func startOwned(cmd *exec.Cmd) (*ownedProcess, error) {
	cmd.WaitDelay = 2 * time.Second
	group, err := launchGroup(cmd)
	if err != nil {
		return nil, err
	}
	p := &ownedProcess{group: group, done: make(chan struct{})}
	go func() {
		p.err = cmd.Wait()
		close(p.done)
	}()
	return p, nil
}

// stop is called exactly once by the process owner; stopping never races a
// second reader of Wait or leaves the direct child unobserved.
// stop 由进程所有者调用一次；不会与第二个 Wait 竞争，也不会遗漏直接子进程。
func (p *ownedProcess) stop() bool {
	defer p.group.close()
	select {
	case <-p.done:
		return true
	default:
	}
	p.group.terminate()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-p.done:
		return true
	case <-timer.C:
	}
	p.group.kill()
	timer.Reset(3 * time.Second)
	select {
	case <-p.done:
		return true
	case <-timer.C:
		return false
	}
}

func runOwned(ctx context.Context, cmd *exec.Cmd) (result error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	p, err := startOwned(cmd)
	if err != nil {
		return err
	}
	defer func() {
		if !p.stop() {
			result = errors.Join(result, errors.New("cannot stop the owned subprocess"))
		}
	}()
	select {
	case <-p.done:
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return p.err
	case <-ctx.Done():
		return ctx.Err()
	}
}
