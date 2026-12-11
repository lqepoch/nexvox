// Command sbom generates a validated Go module CycloneDX inventory.
// 命令 sbom 生成并校验 Go 模块的 CycloneDX 清单。
package main

import (
	"archive/tar"
	"bytes"
	"context"
	"debug/buildinfo"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

const (
	toolModule   = "github.com/CycloneDX/cyclonedx-gomod"
	toolVersion  = "v1.12.0"
	toolSum      = "h1:OuFUYNhnjpju7RNArOVPPchFPWNobGfhrHODDPKcgZs="
	nexvoxModule = "github.com/lqepoch/nexvox"
	commandLimit = 4 * 1024 * 1024
	archiveLimit = 32 * 1024 * 1024
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("sbom", flag.ContinueOnError)
	flags.SetOutput(stderr)
	root := flags.String("root", ".", "NexVox checkout at the module root")
	tool := flags.String("tool", "", "absolute path to the pinned cyclonedx-gomod binary")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return 0
	} else if err != nil || flags.NArg() != 0 {
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	data, count, total, err := generate(ctx, *root, *tool)
	if err != nil {
		fmt.Fprintf(stderr, "SBOM not produced: %v\n", err)
		return 1
	}
	if _, err := stdout.Write(data); err != nil {
		fmt.Fprintln(stderr, "SBOM output failed")
		return 1
	}
	fmt.Fprintf(stderr, "validated CycloneDX 1.6: %d components, %d selected Go modules including root\n", count, total)
	return 0
}

func generate(ctx context.Context, root, tool string) ([]byte, int, int, error) {
	if err := verifyPin(tool); err != nil {
		return nil, 0, 0, err
	}
	dir, err := filepath.Abs(root)
	if err != nil {
		return nil, 0, 0, errors.New("invalid checkout")
	}
	env := offlineEnv()
	top, err := child(ctx, env, dir, commandLimit, "git", "rev-parse", "--show-prefix")
	if err != nil || strings.TrimSpace(string(top)) != "" {
		return nil, 0, 0, errors.New("use the Git checkout root")
	}
	archive, err := child(ctx, env, dir, archiveLimit, "git", "archive", "--format=tar", "HEAD")
	if err != nil {
		return nil, 0, 0, errors.New("cannot archive committed HEAD")
	}
	snapshot, err := os.MkdirTemp("", "nexvox-sbom-")
	if err != nil {
		return nil, 0, 0, errors.New("cannot allocate a temporary snapshot")
	}
	defer os.RemoveAll(snapshot)
	if err := unpack(snapshot, archive); err != nil {
		return nil, 0, 0, err
	}
	if err := requireNoVCS(snapshot); err != nil {
		return nil, 0, 0, err
	}
	baseline, err := readLockfiles(snapshot)
	if err != nil {
		return nil, 0, 0, err
	}
	if _, err := child(ctx, env, snapshot, commandLimit, "go", "mod", "verify"); err != nil {
		return nil, 0, 0, errors.New("module cache verification failed; warm the public cache first")
	}
	graph, err := collectGraph(ctx, env, snapshot)
	if err != nil {
		return nil, 0, 0, err
	}
	raw, err := child(ctx, env, snapshot, commandLimit, tool,
		"mod", "-test", "-json", "-notimestamp", "-noserial", "-short-purls", "-output-version", "1.6", "-type", "application", ".")
	if err != nil {
		return nil, 0, 0, errors.New("pinned CycloneDX generator failed")
	}
	after, err := readLockfiles(snapshot)
	if err != nil || after != baseline {
		return nil, 0, 0, errors.New("module lock files changed during offline generation")
	}
	if err := validate(raw, graph); err != nil {
		return nil, 0, 0, err
	}
	return raw, len(graph.required), len(graph.modules) + 1, nil
}

func verifyPin(path string) error {
	if !filepath.IsAbs(path) {
		return errors.New("provide an absolute path to the pinned CycloneDX binary")
	}
	info, err := buildinfo.ReadFile(path)
	if err != nil || info.Path != toolModule+"/cmd/cyclonedx-gomod" ||
		info.Main.Path != toolModule || info.Main.Version != toolVersion || info.Main.Sum != toolSum ||
		info.Main.Replace != nil || info.GoVersion != runtime.Version() {
		return errors.New("CycloneDX binary does not match the pinned module, checksum, and Go version")
	}
	for _, setting := range info.Settings {
		if setting.Key == "-trimpath" && setting.Value == "true" {
			return nil
		}
	}
	return errors.New("build the pinned CycloneDX binary with -trimpath")
}

func offlineEnv() []string {
	// Inherit only local runtime/cache locations, not credentials, proxies, or Go project settings.
	// 仅继承本地运行与缓存目录，不继承凭据、代理或 Go 项目设置。
	keys := []string{"PATH", "SystemRoot", "TMPDIR", "TMP", "TEMP", "HOME", "USERPROFILE", "LOCALAPPDATA", "XDG_CACHE_HOME", "GOCACHE", "GOMODCACHE", "GOPATH"}
	var env []string
	for _, key := range keys {
		if value, ok := os.LookupEnv(key); ok {
			env = append(env, key+"="+value)
		}
	}
	return append(env, "GOWORK=off", "GOENV=off", "GOPROXY=off", "GOSUMDB=off",
		"GOTOOLCHAIN=local", "GOVCS=*:off", "GOFLAGS=-mod=readonly -buildvcs=false", "CGO_ENABLED=0",
		"GOOS="+runtime.GOOS, "GOARCH="+runtime.GOARCH, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
}

type limitedBuffer struct {
	buf   bytes.Buffer
	limit int
}

func (b *limitedBuffer) Write(data []byte) (int, error) {
	if len(data) > b.limit-b.buf.Len() {
		return 0, errors.New("subprocess output exceeds limit")
	}
	return b.buf.Write(data)
}

func child(ctx context.Context, env []string, dir string, limit int, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env, cmd.Dir, cmd.WaitDelay = env, dir, time.Second
	out := limitedBuffer{limit: limit}
	cmd.Stdout, cmd.Stderr = &out, io.Discard
	if err := cmd.Run(); err != nil {
		return nil, err
	}
	return out.buf.Bytes(), nil
}

func unpack(root string, data []byte) error {
	if len(data) > archiveLimit {
		return errors.New("committed archive exceeds limit")
	}
	tr := tar.NewReader(bytes.NewReader(data))
	var written int64
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return errors.New("invalid committed archive")
		}
		if hdr.Typeflag == tar.TypeXGlobalHeader {
			continue
		}
		name := strings.TrimSuffix(hdr.Name, "/")
		local, err := filepath.Localize(name)
		if err != nil || name == "." || strings.Contains(name, "\\") ||
			hasGitPath(name) {
			return errors.New("unsafe path in committed archive")
		}
		target := filepath.Join(root, local)
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0700); err != nil {
				return errors.New("cannot create snapshot directory")
			}
		case tar.TypeReg:
			if hdr.Size < 0 || hdr.Size > archiveLimit-written {
				return errors.New("snapshot exceeds size limit")
			}
			if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
				return errors.New("cannot create snapshot parent")
			}
			f, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err != nil {
				return errors.New("cannot create snapshot file")
			}
			n, copyErr := io.CopyN(f, tr, hdr.Size)
			if err := f.Close(); err != nil || copyErr != nil {
				return errors.New("cannot write snapshot")
			}
			written += n
		default:
			return errors.New("snapshot contains unsupported links or special files")
		}
	}
}

func hasGitPath(name string) bool {
	for part := range strings.SplitSeq(name, "/") {
		if strings.EqualFold(part, ".git") {
			return true
		}
	}
	return false
}

func requireNoVCS(dir string) error {
	dir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return errors.New("cannot validate temporary directory")
	}
	for {
		if _, err := os.Lstat(filepath.Join(dir, ".git")); !errors.Is(err, fs.ErrNotExist) {
			return errors.New("temporary directory must be outside every Git checkout")
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return nil
		}
		dir = parent
	}
}

func readLockfiles(dir string) ([2]string, error) {
	var locked [2]string
	for i, name := range []string{"go.mod", "go.sum"} {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || len(b) == 0 || len(b) > commandLimit {
			return locked, errors.New("NexVox module lock files are absent or invalid")
		}
		locked[i] = string(b)
	}
	return locked, nil
}
