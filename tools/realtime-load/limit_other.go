//go:build !linux && !darwin

package main

import "errors"

// checkDescriptors bounds the run conservatively when no FD probe is available.
// checkDescriptors 在无法探测文件描述符限额时采用保守的试验上限。
func checkDescriptors(peers int) (uint64, error) {
	if peers > 1000 {
		return 0, errors.New("this host cannot prove socket headroom for more than 1000 peers")
	}
	return 0, nil
}
