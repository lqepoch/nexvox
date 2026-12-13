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

func runAWSEmulator(ctx context.Context, root, directory, valkey string, wss32 bool, output io.Writer) (result error) {
	if err := validateValkeyArchive(valkey); err != nil {
		return err
	}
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
	valkeyPath, err := stageValkeyArchive(ctx, root, work, valkey)
	if err != nil {
		return err
	}
	// Reuse the existing proven integration cases without adding another suite.
	// 复用已验证的现有集成测试，不再增加一套测试。
	steps := [][]string{{"-timeout=80s", "./internal/infrastructure/dynamo", "./internal/app/localchat", "-run",
		"^(TestDynamoDBLocalProtectedSessionFreshWorldSubscriptions|TestDynamoDBLocalProtectedSessionAuthorityThroughREST|TestAWSEmulatorProtectedWorldSendFencing|TestAWSEmulatorProtectedRESTSend|TestAWSEmulatorProtectedIdleRevocation|TestDynamoDBLocalAuthorizedSendAcceptance)$"},
		{"-timeout=35s", "./internal/infrastructure/dynamo", "-run", "^TestAWSEmulatorProtectedShardLeaseHandoff$"},
		{"-timeout=25s", "./internal/infrastructure/dynamo", "-run", "^TestAWSEmulatorPrivate(SendFencedAcceptance|BlockFencesBothDirections)$"}, {"-timeout=20s", "./internal/infrastructure/dynamo", "-run", "^TestAWSEmulatorProtectedTypedGroupAdmission$"}}
	env := append(systemEnv(), "HOME="+work, "USERPROFILE="+work, "TMPDIR="+work, "TMP="+work, "TEMP="+work,
		"GOCACHE="+caches.GOCACHE, "GOMODCACHE="+caches.GOMODCACHE, "GOTOOLCHAIN=local",
		"GOPROXY=off", "GOSUMDB=off", "GOWORK=off", "GOENV=off", "AWS_EC2_METADATA_DISABLED=true",
		"NEXVOX_DYNAMO_LOCAL_TEST=1", portMarker+port, localfixture.AWSEmulatorDirEnv+"="+directory)
	if _, err := fmt.Fprintln(output, "Owned AWS Emulator verified via loopback TLS and STS account 000000000000"); err != nil {
		return errors.New("cannot report AWS Emulator identity")
	}
	if valkeyPath != "" {
		// The formal host case now completes the owned TLS broker round trip as well.
		// 正式宿主用例现在也完成自有 TLS 中间件往返。
		steps[0][0] = "-timeout=90s"
		env = append(env, "NEXVOX_DYNAMO_VALKEY_SERVER="+valkeyPath, "NEXVOX_VALKEY_TLS_CLUSTER_SERVER="+valkeyPath)
		formalBinary := filepath.Join(work, "nexvox-protected-emulator")
		if runtime.GOOS == "windows" {
			formalBinary += ".exe"
		}
		build := exec.Command(goPath, "build", "-mod=readonly", "-o", formalBinary, "./cmd/nexvox")
		build.Dir, build.Env, build.Stdout, build.Stderr = root, env, output, output
		if err := runOwned(ctx, build); err != nil {
			return errors.New("could not build the actual protected emulator command")
		}
		env = append(env, "NEXVOX_PROTECTED_COMMAND="+formalBinary)
		commandTimeout := "-timeout=25s"
		if wss32 {
			env = append(env, "NEXVOX_PROTECTED_NATIVE_WORLD_CALIBRATION=wss32")
			commandTimeout = "-timeout=60s"
		}
		steps = append(steps, []string{commandTimeout, "./internal/infrastructure/dynamo",
			"-run", "^TestAWSEmulatorProtectedNativeCommand$"}, []string{"-timeout=25s", "./internal/infrastructure/dynamo",
			"-run", "^TestAWSEmulatorProtectedNativeLeasedWriter$"}, []string{"-timeout=32s", "./internal/infrastructure/dynamo",
			"-run", "^TestAWSEmulatorProtectedNativeDueWriter$"}, []string{"-timeout=38s", "./internal/infrastructure/dynamo",
			"-run", "^TestAWSEmulatorProtectedNativeSnapshotWriter$"}, []string{"-timeout=38s", "./internal/infrastructure/dynamo",
			"-run", "^TestAWSEmulatorProtectedNativeSnapshotSharedPosition$"}, []string{"-timeout=45s", "./internal/infrastructure/dynamo",
			"-run", "^TestAWSEmulatorProtectedNativeWorldReply$"}, []string{"-timeout=45s", "./internal/infrastructure/dynamo",
			"-run", "^TestAWSEmulatorProtectedSelfConnectionsAcrossNativeNodes$"}, []string{"-timeout=68s", "./internal/infrastructure/dynamo",
			"-run", "^TestAWSEmulatorProtectedNativeWorldReportReview$"}, []string{"-timeout=23s", "./internal/infrastructure/dynamo",
			"-run", "^TestAWSEmulatorProtectedNativeWorldRecoveryFloor$"}, []string{"-timeout=25s", "./internal/infrastructure/dynamo",
			"-run", "^TestAWSEmulatorProtectedNativePrivateDirectoryCommand$"}, []string{"-timeout=40s", "./internal/infrastructure/dynamo",
			"-run", "^TestAWSEmulatorProtectedNativePrivateInbox$"}, []string{"-timeout=45s", "./internal/infrastructure/dynamo",
			"-run", "^TestAWSEmulatorProtectedNativeTimedEventControl$"}, []string{"-timeout=48s", "./internal/infrastructure/dynamo",
			"-run", "^TestAWSEmulatorProtectedNativeEventRosterStatus$"}, []string{"-timeout=20s", "./internal/infrastructure/dynamo",
			"-run", "^TestAWSEmulatorProtectedRESTSendHostStream$"}, valkeyBaselineArgs(true), []string{"-timeout=28s", "./internal/realtime/centrifuge/valkey",
			"-run", "^TestOwned(ProtectedValkeyProfileRequiresExclusiveTLSAndCredentials|TLSPrimaryDNSFollows(Replacement|PromotedReplica)|TLSValkeySharedPositionNativeComparison)$"})
	}
	for _, step := range steps {
		cmd := exec.Command(goPath, append([]string{"test", "-mod=readonly", "-race", "-count=1", "-v"}, step...)...)
		cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = root, env, output, output
		if err := runOwned(ctx, cmd); err != nil {
			return errors.New("owned AWS Emulator integration tests failed or were canceled")
		}
	}
	return ctx.Err()
}
