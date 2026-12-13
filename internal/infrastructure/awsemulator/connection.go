// Package awsemulator opens only a verified, explicitly selected local AWS Emulator.
// awsemulator 包只连接经过验证且显式选择的本地 AWS Emulator。
package awsemulator

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sts"
)

// Region is the fixed local emulator region; it is not a deployable target selector.
// Region 是固定的本地模拟器区域，不用于选择可部署目标。
const Region = "us-east-1"

const httpTimeout = 4 * time.Second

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
	if _, err := loopbackHost(port); err != nil {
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

// Connection owns one authenticated, loopback-only provider connection.
// Connection 持有单条经过认证、仅使用回环地址的提供方连接。
type Connection struct {
	access    emulatorAccess
	host      string
	transport *http.Transport
}

// Open verifies the simulated STS identity before making the local connection available.
// Open 先核验模拟 STS 身份，再提供本地连接。
func Open(ctx context.Context, dir string) (*Connection, error) {
	if ctx == nil || ctx.Err() != nil {
		return nil, errors.New("AWS Emulator verification canceled")
	}
	ctx, cancel := context.WithTimeout(ctx, httpTimeout)
	defer cancel()
	access, err := localAccess(dir)
	if err != nil {
		return nil, err
	}
	host, err := loopbackHost(access.port)
	if err != nil {
		return nil, err
	}
	emulator := &Connection{access: access, host: host, transport: directTransport(host, access.tls)}
	identity, err := sts.NewFromConfig(emulator.SDK()).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil || ctx.Err() != nil || identity == nil || aws.ToString(identity.Account) != "000000000000" || aws.ToString(identity.Arn) != "arn:aws:iam::000000000000:user/emulator" {
		emulator.Close()
		return nil, errors.New("AWS Emulator identity verification failed")
	}
	return emulator, nil
}

// SDK constructs a local SDK configuration with no endpoint or credential discovery.
// SDK 构建不执行端点发现或凭证发现的本地 SDK 配置。
func (a *Connection) SDK() aws.Config {
	return aws.Config{
		Region: Region, AccountIDEndpointMode: aws.AccountIDEndpointModeDisabled, Retryer: func() aws.Retryer { return aws.NopRetryer{} },
		BaseEndpoint: aws.String("https://" + a.host),
		Credentials:  aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) { return a.access.credentials, nil }),
		HTTPClient:   newEmulatorHTTP(guardedTransport{host: a.host, transport: a.transport}),
	}
}

func newEmulatorHTTP(transport http.RoundTripper) *http.Client {
	return &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Timeout:       httpTimeout,
	}
}

var poolSuffix = regexp.MustCompile(`^[A-Za-z0-9]{1,100}$`)

// CognitoJWKS accepts only this local region's configured Cognito issuer and fetches over loopback.
// CognitoJWKS 仅接受本地区域配置的 Cognito 签发方，并通过回环地址获取公钥。
func (a *Connection) CognitoJWKS(ctx context.Context, issuer string) ([]byte, error) {
	pool, ok := strings.CutPrefix(issuer, "https://cognito-idp."+Region+".amazonaws.com/")
	if !ok {
		return nil, errors.New("invalid AWS Emulator Cognito issuer")
	}
	return a.UserPoolJWKS(ctx, pool)
}

// UserPoolJWKS fetches only the selected local pool's discovery key document from the owned emulator.
// UserPoolJWKS 仅从自有模拟器获取所选本地用户池的公钥发现文档。
func (a *Connection) UserPoolJWKS(ctx context.Context, pool string) ([]byte, error) {
	suffix, ok := strings.CutPrefix(pool, Region+"_")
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
func (a *Connection) CognitoHostedRequest(ctx context.Context, method string, endpoint *url.URL, form url.Values) (*http.Response, error) {
	if endpoint == nil || endpoint.Scheme != "https" || endpoint.Host != a.host || endpoint.User != nil || endpoint.Fragment != "" ||
		endpoint.Opaque != "" || endpoint.RawPath != "" || !(method == http.MethodGet && form == nil || method == http.MethodPost && form != nil) {
		return nil, errors.New("refused a Cognito hosted request outside the owned local boundary")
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
func (a *Connection) Close() { a.transport.CloseIdleConnections() }

// Port returns the verified local emulator port.
// Port 返回已验证的本地模拟器端口。
func (a *Connection) Port() string { return a.access.port }

func loopbackHost(port string) (string, error) {
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 || strconv.FormatUint(n, 10) != port {
		return "", errors.New("AWS Emulator requires a canonical nonzero port")
	}
	return netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(n)).String(), nil
}

func directTransport(host string, tlsConfig *tls.Config) *http.Transport {
	dialer := net.Dialer{Timeout: time.Second}
	return &http.Transport{
		TLSClientConfig: tlsConfig,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			if network != "tcp" || address != host {
				return nil, errors.New("AWS Emulator blocked a non-local dial")
			}
			return dialer.DialContext(ctx, "tcp4", host)
		},
	}
}

type guardedTransport struct {
	host      string
	transport *http.Transport
}

func (g guardedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, errors.New("AWS Emulator rejected a missing request target")
	}
	u := req.URL
	if req.Method != http.MethodPost || u.Host != g.host || u.Scheme != "https" || u.User != nil || u.Opaque != "" ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.RawPath != "" && u.RawPath != "/") ||
		(u.Path != "" && u.Path != "/") || (req.Host != "" && req.Host != g.host) {
		return nil, errors.New("AWS Emulator refused a request outside the owned TLS endpoint")
	}
	return g.transport.RoundTrip(req)
}
