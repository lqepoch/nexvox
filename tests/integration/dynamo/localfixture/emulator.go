package localfixture

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sts"
)

// AWSEmulatorDirEnv carries the explicit run directory to native tests.
// AWSEmulatorDirEnv 将显式运行目录传入原生测试。
const AWSEmulatorDirEnv = "NEXVOX_AWS_EMULATOR_DIR"

type emulatorAccess struct {
	port        string
	tls         *tls.Config
	credentials aws.Credentials
}

func localAccess(dir string) (emulatorAccess, error) {
	if !filepath.IsAbs(dir) {
		return emulatorAccess{}, errors.New("AWS Emulator state directory must be absolute")
	}
	dir = filepath.Clean(dir)
	port := filepath.Base(dir)
	if _, err := fixtureHost(port); err != nil {
		return emulatorAccess{}, err
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() {
		return emulatorAccess{}, errors.New("AWS Emulator state directory is unavailable")
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return emulatorAccess{}, errors.New("cannot open AWS Emulator state directory")
	}
	defer root.Close()
	bundle, err := readEmulatorFile(root, "ca.pem", 64*1024)
	pool := x509.NewCertPool()
	if err != nil || !pool.AppendCertsFromPEM(bundle) {
		return emulatorAccess{}, errors.New("invalid AWS Emulator CA")
	}
	raw, err := readEmulatorFile(root, "emulator_credentials", 4096)
	if err != nil {
		return emulatorAccess{}, err
	}
	creds, err := emulatorCredentials(string(raw))
	if err != nil {
		return emulatorAccess{}, err
	}
	return emulatorAccess{port: port, tls: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}, credentials: creds}, nil
}

func readEmulatorFile(root *os.Root, name string, limit int64) ([]byte, error) {
	unavailable := errors.New("missing or oversized AWS Emulator state file")
	fi, err := root.Lstat(name)
	if err != nil || !fi.Mode().IsRegular() || fi.Size() < 1 || fi.Size() > limit {
		return nil, unavailable
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, unavailable
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || len(data) == 0 || int64(len(data)) > limit {
		return nil, unavailable
	}
	return data, nil
}

func emulatorCredentials(raw string) (aws.Credentials, error) {
	invalid := errors.New("AWS Emulator credentials must be from this local run")
	values := map[string]string{}
	profile := false
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		if line == "[default]" && !profile {
			profile = true
			continue
		}
		name, value, ok := strings.Cut(line, "=")
		name, value = strings.TrimSpace(name), strings.TrimSpace(value)
		if !profile || !ok || value == "" || values[name] != "" || name != "aws_access_key_id" && name != "aws_secret_access_key" {
			return aws.Credentials{}, invalid
		}
		values[name] = value
	}
	key, secret := values["aws_access_key_id"], values["aws_secret_access_key"]
	if !strings.HasPrefix(key, "EMULATOR") || len(key) <= len("EMULATOR") || secret == "" {
		return aws.Credentials{}, invalid
	}
	return aws.Credentials{AccessKeyID: key, SecretAccessKey: secret, Source: "owned-emulator"}, nil
}

// VerifyAWSEmulator proves local identity before running any DynamoDB tests.
// VerifyAWSEmulator 在运行任何 DynamoDB 测试前确认本地身份。
func VerifyAWSEmulator(ctx context.Context, dir string) (string, error) {
	access, err := localAccess(dir)
	if err != nil {
		return "", err
	}
	host, err := fixtureHost(access.port)
	if err != nil {
		return "", err
	}
	transport := directTransport(host, access.tls)
	defer transport.CloseIdleConnections()
	identity, err := sts.New(sts.Options{
		Region: fixtureRegion, Retryer: aws.NopRetryer{}, BaseEndpoint: aws.String("https://" + host),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) { return access.credentials, nil }),
		HTTPClient: &http.Client{
			Transport:     guardedTransport{host: host, scheme: "https", transport: transport},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Timeout:       emulatorHTTPTimeout,
		},
	}).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil || identity == nil || aws.ToString(identity.Account) != "000000000000" || aws.ToString(identity.Arn) != "arn:aws:iam::000000000000:user/emulator" {
		return "", errors.New("AWS Emulator identity verification failed")
	}
	return access.port, nil
}
