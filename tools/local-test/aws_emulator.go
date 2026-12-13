package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"time"

	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

func runAWSEmulator(ctx context.Context, root, directory string, output io.Writer) (result error) {
	check, stop := context.WithTimeout(ctx, 5*time.Second)
	port, err := localfixture.VerifyAWSEmulator(check, directory)
	stop()
	if err != nil {
		return err
	}
	goPath := filepath.Join(runtime.GOROOT(), "bin", "go")
	if runtime.GOOS == "windows" {
		goPath += ".exe"
	}
	caches, err := goCaches(ctx, root, goPath)
	if err != nil {
		return err
	}
	work, err := os.MkdirTemp("", "nexvox-aws-emulator-")
	if err != nil {
		return errors.New("cannot create a private test directory")
	}
	defer func() {
		if os.RemoveAll(work) != nil {
			result = errors.Join(result, errors.New("cannot remove the private test directory"))
		}
	}()
	// Reuse the existing proven integration cases without adding another suite.
	// 复用已验证的现有集成测试，不再增加一套测试。
	cmd := exec.Command(goPath, "test", "-mod=readonly", "-race", "-count=1", "-v", "-timeout=80s",
		"./internal/infrastructure/dynamo", "./internal/app/localchat", "-run",
		"^(TestDynamoDBLocalProtectedSessionFreshWorldSubscriptions|TestDynamoDBLocalProtectedSessionAuthorityThroughREST|TestAWSEmulatorProtectedWorldSendFencing|TestAWSEmulatorProtectedRESTSend|TestDynamoDBLocalAuthorizedSendAcceptance)$")
	cmd.Dir, cmd.Stdout, cmd.Stderr = root, output, output
	cmd.Env = append(systemEnv(), "HOME="+work, "USERPROFILE="+work, "TMPDIR="+work, "TMP="+work, "TEMP="+work,
		"GOCACHE="+caches.GOCACHE, "GOMODCACHE="+caches.GOMODCACHE, "GOTOOLCHAIN=local",
		"GOPROXY=off", "GOSUMDB=off", "GOWORK=off", "GOENV=off", "AWS_EC2_METADATA_DISABLED=true",
		"NEXVOX_DYNAMO_LOCAL_TEST=1", portMarker+port, localfixture.AWSEmulatorDirEnv+"="+directory)
	if _, err := fmt.Fprintln(output, "Owned AWS Emulator verified via loopback TLS and STS account 000000000000"); err != nil {
		return errors.New("cannot report AWS Emulator identity")
	}
	if err := runOwned(ctx, cmd); err != nil {
		return errors.New("owned AWS Emulator integration tests failed or were canceled")
	}
	return ctx.Err()
}
