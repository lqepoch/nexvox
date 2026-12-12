//go:build !linux && !darwin

package devhost

import "os"

// Fail closed where this command cannot prove owner-only input access.
// 无法证明输入仅属主可访问的平台一律拒绝。
func ownerOnly(os.FileInfo) bool { return false }

func openFixture(string) (*os.File, error) { return nil, errFixture }
