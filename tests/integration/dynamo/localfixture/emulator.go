package localfixture

import (
	"context"

	"github.com/lqepoch/nexvox/internal/infrastructure/awsemulator"
)

// AWSEmulatorDirEnv carries the explicit run directory to native tests.
// AWSEmulatorDirEnv 将显式运行目录传入原生测试。
const AWSEmulatorDirEnv = "NEXVOX_AWS_EMULATOR_DIR"

// AWSEmulator is the verified provider used by native fixtures.
// AWSEmulator 是原生夹具所用的已验证提供方。
type AWSEmulator = awsemulator.Connection

// OpenAWSEmulator verifies the owned TLS connection used by native fixtures.
// OpenAWSEmulator 核验原生夹具所用的自有 TLS 连接。
func OpenAWSEmulator(ctx context.Context, dir string) (*AWSEmulator, error) {
	return awsemulator.Open(ctx, dir)
}

// VerifyAWSEmulator proves local identity before running any DynamoDB tests.
// VerifyAWSEmulator 在运行任何 DynamoDB 测试前确认本地身份。
func VerifyAWSEmulator(ctx context.Context, dir string) (string, error) {
	emulator, err := OpenAWSEmulator(ctx, dir)
	if err != nil {
		return "", err
	}
	defer emulator.Close()
	return emulator.Port(), nil
}
