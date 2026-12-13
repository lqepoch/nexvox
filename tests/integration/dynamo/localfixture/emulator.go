package localfixture

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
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

// AWSEmulator owns one authenticated, loopback-only provider connection.
// AWSEmulator 持有单条经过认证、仅使用回环地址的提供方连接。
type AWSEmulator struct {
	access    emulatorAccess
	host      string
	transport *http.Transport
}

// OpenAWSEmulator verifies the simulated STS identity before making the test connection available.
// OpenAWSEmulator 先核验模拟 STS 身份，再提供测试连接。
func OpenAWSEmulator(ctx context.Context, dir string) (*AWSEmulator, error) {
	access, err := localAccess(dir)
	if err != nil {
		return nil, err
	}
	host, err := fixtureHost(access.port)
	if err != nil {
		return nil, err
	}
	emulator := &AWSEmulator{access: access, host: host, transport: directTransport(host, access.tls)}
	identity, err := sts.NewFromConfig(emulator.SDK()).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil || identity == nil || aws.ToString(identity.Account) != "000000000000" || aws.ToString(identity.Arn) != "arn:aws:iam::000000000000:user/emulator" {
		emulator.Close()
		return nil, errors.New("AWS Emulator identity verification failed")
	}
	return emulator, nil
}

// SDK constructs a test SDK configuration with no endpoint or credential discovery.
// SDK 构建不执行端点发现或凭证发现的测试 SDK 配置。
func (a *AWSEmulator) SDK() aws.Config {
	return aws.Config{
		Region: fixtureRegion, Retryer: func() aws.Retryer { return aws.NopRetryer{} },
		BaseEndpoint: aws.String("https://" + a.host),
		Credentials:  aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) { return a.access.credentials, nil }),
		HTTPClient:   newEmulatorHTTP(guardedTransport{host: a.host, scheme: "https", transport: a.transport}),
	}
}

func newEmulatorHTTP(transport http.RoundTripper) *http.Client {
	return &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Timeout:       emulatorHTTPTimeout,
	}
}

var poolSuffix = regexp.MustCompile(`^[A-Za-z0-9]{1,100}$`)

// UserPoolJWKS fetches only the selected fixture pool's discovery key document from the owned emulator.
// UserPoolJWKS 仅从自有模拟器获取所选测试用户池的公钥发现文档。
func (a *AWSEmulator) UserPoolJWKS(ctx context.Context, pool string) ([]byte, error) {
	suffix, ok := strings.CutPrefix(pool, fixtureRegion+"_")
	if !ok || !poolSuffix.MatchString(suffix) {
		return nil, errors.New("invalid AWS Emulator user pool")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+a.host+"/"+pool+"/.well-known/jwks.json", nil)
	if err != nil {
		return nil, errors.New("invalid AWS Emulator key request")
	}
	resp, err := newEmulatorHTTP(a.transport).Do(req)
	if err != nil {
		return nil, errors.New("AWS Emulator key request failed")
	}
	defer resp.Body.Close()
	kind, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || resp.StatusCode != http.StatusOK || (kind != "application/json" && kind != "application/jwk-set+json") {
		return nil, errors.New("invalid AWS Emulator key response")
	}
	const limit = 64 * 1024
	keys, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(keys) == 0 || len(keys) > limit {
		return nil, errors.New("invalid AWS Emulator key size")
	}
	return keys, nil
}

// CognitoHostedRequest sends a form or discovery request only to the owned emulator.
// CognitoHostedRequest 仅向自有模拟器发送表单或发现请求。
func (a *AWSEmulator) CognitoHostedRequest(ctx context.Context, method string, endpoint *url.URL, form url.Values) (*http.Response, error) {
	if endpoint == nil || endpoint.Scheme != "https" || endpoint.Host != a.host || endpoint.User != nil || endpoint.Fragment != "" ||
		endpoint.Opaque != "" || endpoint.RawPath != "" || !(method == http.MethodGet && form == nil || method == http.MethodPost && form != nil) {
		return nil, errors.New("refused a Cognito hosted request outside the owned test boundary")
	}
	path := endpoint.Path
	switch method {
	case http.MethodGet:
		if !strings.HasSuffix(path, "/.well-known/openid-configuration") && !strings.HasSuffix(path, "/oauth2/authorize") {
			return nil, errors.New("invalid Cognito discovery or authorization path")
		}
	case http.MethodPost:
		if !strings.HasSuffix(path, "/login") && !strings.HasSuffix(path, "/oauth2/token") {
			return nil, errors.New("invalid Cognito login or token path")
		}
	}
	var body io.Reader
	if form != nil {
		body = strings.NewReader(form.Encode())
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), body)
	if err != nil {
		return nil, errors.New("invalid owned Cognito hosted request")
	}
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	response, err := newEmulatorHTTP(a.transport).Do(req)
	if err != nil {
		return nil, errors.New("owned Cognito hosted request failed")
	}
	return response, nil
}

// Close releases idle connections to the local emulator.
// Close 释放到本地模拟器的空闲连接。
func (a *AWSEmulator) Close() { a.transport.CloseIdleConnections() }

// VerifyAWSEmulator proves local identity before running any DynamoDB tests.
// VerifyAWSEmulator 在运行任何 DynamoDB 测试前确认本地身份。
func VerifyAWSEmulator(ctx context.Context, dir string) (string, error) {
	emulator, err := OpenAWSEmulator(ctx, dir)
	if err != nil {
		return "", err
	}
	defer emulator.Close()
	return emulator.access.port, nil
}
