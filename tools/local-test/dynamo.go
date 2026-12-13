package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

const (
	dynamoDigest = "7a94eb65f81aee270738751a4e5e3e6a7ad02a5d25194f55b83e08ec2ba6342b"
	valkeyMember = "valkey-9.2.2-jammy-x86_64/bin/valkey-server"
	portMarker   = "NEXVOX_DYNAMO_LOCAL_PORT="
)

func runDynamo(ctx context.Context, root, archive, valkey string, output io.Writer) (result error) {
	if !dynamoPlatform(runtime.GOOS, runtime.GOARCH) {
		return errors.New("no pinned DynamoDB Local native library for this platform")
	}
	if err := validateValkeyArchive(valkey); err != nil {
		return err
	}
	goPath := filepath.Join(runtime.GOROOT(), "bin", "go")
	if runtime.GOOS == "windows" {
		goPath += ".exe"
	}
	javaPath, err := exec.LookPath("java")
	if err != nil || !filepath.IsAbs(javaPath) {
		return errors.New("Java 21 is required on PATH")
	}
	caches, err := goCaches(ctx, root, goPath)
	if err != nil {
		return err
	}
	work, err := os.MkdirTemp("", "nexvox-dynamo-local-")
	if err != nil {
		return errors.New("cannot create a private fixture directory")
	}
	defer func() {
		if os.RemoveAll(work) != nil {
			result = errors.Join(result, errors.New("cannot remove the fixture directory"))
		}
	}()
	home, tmp, dist := filepath.Join(work, "home"), filepath.Join(work, "tmp"), filepath.Join(work, "dist")
	for _, dir := range []string{home, tmp, dist} {
		if err := os.Mkdir(dir, 0700); err != nil {
			return errors.New("cannot prepare private fixture directories")
		}
	}
	snapshot := filepath.Join(work, "emulator.tar.gz")
	if err := pinnedArchive(ctx, archive, snapshot, dynamoDigest); err != nil {
		return err
	}
	if err := unpack(ctx, snapshot, dist, ""); err != nil {
		return errors.New("cannot unpack the pinned DynamoDB Local archive")
	}
	valkeyPath, err := stageValkeyArchive(ctx, root, work, valkey)
	if err != nil {
		return err
	}
	env := append(systemEnv(), "HOME="+home, "USERPROFILE="+home, "TMPDIR="+tmp, "TMP="+tmp, "TEMP="+tmp)
	dest := &readyPort{port: make(chan int, 1)}
	cl := filepath.Join(dist, "DynamoDBLocal.jar") + string(os.PathListSeparator) + filepath.Join(dist, "DynamoDBLocal_lib", "*")
	jvm := exec.Command(javaPath, "-Duser.home="+home, "-Djava.io.tmpdir="+tmp,
		"-Djava.library.path="+filepath.Join(dist, "DynamoDBLocal_lib"), "-cp", cl,
		filepath.Join(root, "tests", "integration", "dynamo", "Loopback.java"))
	jvm.Dir, jvm.Env, jvm.Stdout, jvm.Stderr = work, env, dest, io.Discard
	server, err := startOwned(jvm)
	if err != nil {
		return errors.New("cannot start the official local emulator")
	}
	defer func() {
		if !server.stop() {
			result = errors.Join(result, errors.New("cannot stop the owned local emulator"))
		}
	}()
	ready, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	port, err := awaitPort(ready, dest.port, server.done)
	if err != nil {
		return err
	}

	tests, stopTests := context.WithCancel(ctx)
	defer stopTests()
	go func() {
		select {
		case <-server.done:
			stopTests()
		case <-tests.Done():
		}
	}()
	env = append(env, "GOCACHE="+caches.GOCACHE, "GOMODCACHE="+caches.GOMODCACHE, "GOTOOLCHAIN=local",
		"GOPROXY=off", "GOSUMDB=off", "GOWORK=off", "GOENV=off",
		"NEXVOX_DYNAMO_LOCAL_TEST=1", portMarker+strconv.Itoa(port))
	steps := [][]string{
		{"-timeout=45s", "./tests/integration/dynamo/...", "./internal/infrastructure/dynamo"},
		{"-timeout=25s", "./internal/app/localchat", "-run", "^TestDynamoDBLocalAuthorizedSendAcceptance$"},
	}
	if valkeyPath != "" {
		env = append(env, "NEXVOX_DYNAMO_VALKEY_SERVER="+valkeyPath)
		steps = append(steps, valkeyBaselineArgs(false))
	}
	for _, step := range steps {
		cmd := exec.Command(goPath, append([]string{"test", "-mod=readonly", "-race", "-count=1", "-v"}, step...)...)
		cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = root, env, output, output
		if err := runOwned(tests, cmd); err != nil {
			return errors.New("owned DynamoDB Local integration suite failed or was canceled")
		}
	}
	return tests.Err()
}

func validateValkeyArchive(archive string) error {
	if archive != "" && (runtime.GOOS != "linux" || runtime.GOARCH != "amd64" || !filepath.IsAbs(archive)) {
		return errors.New("optional Valkey archive requires Linux amd64 and an absolute archive path")
	}
	return nil
}

func stageValkeyArchive(ctx context.Context, root, work, archive string) (string, error) {
	if archive == "" {
		return "", nil
	}
	digest, err := valkeyArchiveSHA256(root)
	if err != nil {
		return "", err
	}
	snapshot := filepath.Join(work, "valkey.tar.gz")
	if err := pinnedArchive(ctx, archive, snapshot, digest); err != nil {
		return "", err
	}
	if err := unpack(ctx, snapshot, work, valkeyMember); err != nil {
		return "", errors.New("cannot unpack the pinned Valkey server member")
	}
	return filepath.Join(work, "valkey-server"), nil
}

func valkeyBaselineArgs(emulator bool) []string {
	if emulator {
		return []string{"-timeout=45s", "./tests/integration/broker", "-run",
			"^(TestDynamoDBLocalV2ToValkeyCrossNode|TestOwnedWorldRevisionThroughNativeValkeyBroker)$"}
	}
	return []string{"-timeout=30s", "./tests/integration/broker", "-run", "^TestDynamoDBLocalV2ToValkeyCrossNode$"}
}

// Reuse the release checksum maintained for the same Valkey test artifact.
// 重用同一 Valkey 测试制品已有的发布校验值。
func valkeyArchiveSHA256(root string) (string, error) {
	const digestSize = 64
	releaseDir, _, _ := strings.Cut(valkeyMember, "/")
	archiveName := releaseDir + ".tar.gz"
	suffix := "  " + archiveName
	invalid := errors.New("invalid pinned Valkey archive checksum manifest")
	f, err := os.Open(filepath.Join(root, "tools", "realtime-load", "testdata", archiveName+".sha256"))
	if err != nil {
		return "", invalid
	}
	defer f.Close()
	maxSize := digestSize + len(suffix) + 2
	raw, err := io.ReadAll(io.LimitReader(f, int64(maxSize+1)))
	if err != nil || len(raw) > maxSize {
		return "", invalid
	}
	line, newline := strings.CutSuffix(string(raw), "\n")
	digest, named := strings.CutSuffix(strings.TrimSuffix(line, "\r"), suffix)
	if !newline || !named || len(digest) != digestSize || strings.ToLower(digest) != digest {
		return "", invalid
	}
	if _, err := hex.DecodeString(digest); err != nil {
		return "", invalid
	}
	return digest, nil
}

func dynamoPlatform(osName, arch string) bool {
	return arch == "amd64" && (osName == "linux" || osName == "darwin" || osName == "windows") ||
		arch == "arm64" && (osName == "linux" || osName == "darwin")
}

func envEntries(keys ...string) []string {
	var result []string
	for _, key := range keys {
		if value, ok := os.LookupEnv(key); ok {
			result = append(result, key+"="+value)
		}
	}
	return result
}

func systemEnv() []string {
	return envEntries("PATH", "SystemRoot", "WINDIR")
}

type caches struct{ GOCACHE, GOMODCACHE string }

func goCaches(ctx context.Context, root, goPath string) (caches, error) {
	var out bytes.Buffer
	cmd := exec.Command(goPath, "env", "-json", "GOCACHE", "GOMODCACHE")
	cmd.Dir = root
	cmd.Env = append(systemEnv(), envEntries("HOME", "USERPROFILE", "LOCALAPPDATA", "XDG_CACHE_HOME", "GOPATH", "GOCACHE", "GOMODCACHE")...)
	cmd.Env = append(cmd.Env, "GOTOOLCHAIN=local", "GOWORK=off", "GOENV=off", "GOPROXY=off", "GOSUMDB=off")
	cmd.Stdout, cmd.Stderr = &out, io.Discard
	var result caches
	if err := runOwned(ctx, cmd); err != nil || json.Unmarshal(out.Bytes(), &result) != nil ||
		!filepath.IsAbs(result.GOCACHE) || !filepath.IsAbs(result.GOMODCACHE) {
		return caches{}, errors.New("cannot determine local Go module and build cache paths")
	}
	return result, nil
}

// readyPort scans bounded lines without relaying provider output.
// readyPort 扫描有界行，不转发提供方输出。
type readyPort struct {
	port     chan int
	line     [128]byte
	n        int
	skip     bool
	finished bool
}

func (p *readyPort) Write(data []byte) (int, error) {
	for _, b := range data {
		if p.finished {
			break
		}
		if b == '\n' {
			if !p.skip {
				line := strings.TrimSuffix(string(p.line[:p.n]), "\r")
				if raw, present := strings.CutPrefix(line, portMarker); present {
					number, err := strconv.Atoi(raw)
					if err != nil || number < 1 || number > 65535 || strconv.Itoa(number) != raw {
						number = 0
					}
					p.port <- number
					p.finished = true
				}
			}
			p.n, p.skip = 0, false
		} else if p.n < len(p.line) {
			p.line[p.n] = b
			p.n++
		} else {
			p.skip = true
		}
	}
	return len(data), nil
}

func awaitPort(ctx context.Context, ports <-chan int, exited <-chan struct{}) (int, error) {
	select {
	case port := <-ports:
		if port > 0 && ctx.Err() == nil {
			select {
			case <-exited:
			default:
				return port, nil
			}
		}
	case <-exited:
	case <-ctx.Done():
	}
	return 0, errors.New("no verified live loopback emulator listener")
}
