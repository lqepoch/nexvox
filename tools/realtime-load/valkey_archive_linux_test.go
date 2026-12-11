//go:build linux && amd64

package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

const (
	valkeyArchiveMaxBytes = 48 * 1024 * 1024
	valkeyTarMaxBytes     = 112 * 1024 * 1024
	valkeyMemberMaxBytes  = 25 * 1024 * 1024
	valkeyMemberCountMax  = 32
)

//go:embed testdata/valkey-9.2.2-jammy-x86_64.tar.gz.sha256
var valkeyOfficialManifest string

func extractPinnedValkey(ctx context.Context, workspace, source string) (string, error) {
	fields := strings.Fields(valkeyOfficialManifest)
	if len(fields) != 2 {
		return "", errors.New("invalid official Valkey checksum manifest")
	}
	distribution, ok := strings.CutSuffix(fields[1], ".tar.gz")
	if !ok || len(distribution) > 80 || !strings.HasPrefix(distribution, "valkey-") ||
		path.Base(distribution) != distribution || strings.ContainsAny(distribution, "\\\x00") {
		return "", errors.New("invalid official Valkey archive name")
	}
	expected, err := hex.DecodeString(fields[0])
	if err != nil || len(expected) != sha256.Size {
		return "", errors.New("invalid Valkey archive checksum")
	}
	if !filepath.IsAbs(source) {
		return "", errors.New("fixture archive must have an absolute path")
	}
	initial, err := os.Lstat(source)
	if err != nil || !initial.Mode().IsRegular() || initial.Size() < 1 || initial.Size() > valkeyArchiveMaxBytes {
		return "", errors.New("expected a regular bounded Valkey archive")
	}
	input, err := os.OpenFile(source, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return "", err
	}
	defer input.Close()
	opened, err := input.Stat()
	if err != nil || !os.SameFile(initial, opened) {
		return "", errors.New("fixture archive changed while opening")
	}

	// Verify a private immutable-by-construction copy before interpreting tar members.
	// 在解析 tar 成员前先验证私有副本，不直接使用调用方提供的路径。
	archive, err := os.CreateTemp(workspace, "verified-valkey-")
	if err != nil {
		return "", err
	}
	defer archive.Close()
	defer os.Remove(archive.Name())
	digest := sha256.New()
	copied, err := io.Copy(io.MultiWriter(archive, digest), io.LimitReader(archiveContextReader{ctx, input}, valkeyArchiveMaxBytes+1))
	if err != nil {
		return "", err
	}
	if copied > valkeyArchiveMaxBytes || !bytes.Equal(digest.Sum(nil), expected) {
		return "", errors.New("Valkey archive does not match its published SHA-256")
	}
	if _, err = archive.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	return unpackValkeyMember(workspace, distribution, archiveContextReader{ctx, archive})
}

// archiveContextReader checks cancellation between bounded parser reads.
// archiveContextReader 在每次有界解析读取之间检查取消。
type archiveContextReader struct {
	ctx   context.Context
	input io.Reader
}

func (r archiveContextReader) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.input.Read(b)
}

// unpackValkeyMember must only be called with previously verified distributions,
// or with synthetic data in parser tests. No archive paths are used for output.
// 此函数仅处理已验证发行包或解析测试的合成数据；不使用包内路径作为输出。
func unpackValkeyMember(workspace, distribution string, input io.Reader) (string, error) {
	compressed, err := gzip.NewReader(input)
	if err != nil {
		return "", err
	}
	defer compressed.Close()
	bounded := &io.LimitedReader{R: compressed, N: valkeyTarMaxBytes + 1}
	contents := tar.NewReader(bounded)
	members := make(map[string]struct{}, valkeyMemberCountMax)
	binaryPath := filepath.Join(workspace, "valkey-server")
	executableMember := distribution + "/bin/valkey-server"
	for {
		header, err := contents.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", err
		}
		name := strings.TrimSuffix(header.Name, "/")
		if len(name) == 0 || len(name) > 256 || path.Clean(name) != name || strings.ContainsAny(name, "\\\x00") ||
			name != distribution && !strings.HasPrefix(name, distribution+"/") {
			return "", errors.New("Valkey archive member outside the pinned distribution")
		}
		if _, found := members[name]; found || len(members) >= valkeyMemberCountMax {
			return "", errors.New("duplicate or excessive Valkey archive members")
		}
		members[name] = struct{}{}
		if name != executableMember {
			if header.Typeflag != tar.TypeDir && header.Typeflag != tar.TypeReg {
				return "", errors.New("unsupported Valkey archive member type")
			}
			continue
		}
		if header.Name != executableMember || header.Typeflag != tar.TypeReg || header.Size < 1 || header.Size > valkeyMemberMaxBytes {
			return "", errors.New("invalid Valkey executable member")
		}
		output, err := os.OpenFile(binaryPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return "", err
		}
		_, copyErr := io.CopyN(output, contents, header.Size)
		if err = errors.Join(copyErr, output.Close()); err != nil {
			return "", err
		}
	}
	// Drain within the expanded-size limit so gzip checksum errors cannot be missed.
	// 在解包尺寸限制内读完，以免遗漏 gzip 校验错误。
	if _, err = io.Copy(io.Discard, bounded); err != nil {
		return "", err
	}
	if bounded.N == 0 {
		return "", errors.New("Valkey archive exceeded expanded size bound")
	}
	if _, found := members[executableMember]; !found {
		return "", errors.New("missing Valkey executable member")
	}
	if err = os.Chmod(binaryPath, 0700); err != nil {
		return "", err
	}
	return binaryPath, nil
}

func TestValkeyArchiveExtractionRejectsInvalidMembers(t *testing.T) {
	const distribution = "fixture-release"
	executableMember := distribution + "/bin/valkey-server"
	target := tar.Header{Name: executableMember, Mode: 0755, Size: 1, Typeflag: tar.TypeReg}
	for name, headers := range map[string][]tar.Header{
		"duplicate": {target, target},
		"missing":   {},
		"escape":    {target, {Name: distribution + "/../elsewhere", Mode: 0600, Size: 1, Typeflag: tar.TypeReg}},
		"link":      {{Name: executableMember, Linkname: "unexpected", Typeflag: tar.TypeSymlink}},
	} {
		t.Run(name, func(t *testing.T) {
			var data bytes.Buffer
			zipped := gzip.NewWriter(&data)
			archive := tar.NewWriter(zipped)
			for _, entry := range headers {
				if err := archive.WriteHeader(&entry); err != nil {
					t.Fatal(err)
				}
				if entry.Size == 1 {
					if _, err := archive.Write([]byte{1}); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := errors.Join(archive.Close(), zipped.Close()); err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			if _, err := unpackValkeyMember(dir, distribution, &data); err == nil {
				t.Fatal("accepted malformed archive")
			}
			if st, err := os.Stat(filepath.Join(dir, "valkey-server")); err == nil && st.Mode()&0111 != 0 {
				t.Fatal("malformed archive left an executable file")
			}
		})
	}
}
