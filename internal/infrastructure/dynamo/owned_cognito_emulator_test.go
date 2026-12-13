package dynamo

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	cognitoidp "github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider"
	"github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider/types"

	"github.com/lqepoch/nexvox/internal/identity/cognito"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

const (
	testCognitoResource = "nexvox-api"
	testCognitoScope    = testCognitoResource + "/chat"
	testCognitoCallback = "http://localhost:54321/callback"
)

type emulatorAccessToken struct {
	verifier *cognito.Verifier
	token    string
	identity cognito.Identity
	clientID string
	poolID   string
	emulator *localfixture.AWSEmulator
}

func ownedEmulatorAccessToken(t *testing.T) *emulatorAccessToken {
	t.Helper()
	dir, explicit := os.LookupEnv(localfixture.AWSEmulatorDirEnv)
	if !explicit {
		return nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	emulator, err := localfixture.OpenAWSEmulator(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(emulator.Close)
	sdk := emulator.SDK()
	client := cognitoidp.NewFromConfig(sdk)
	pool, err := client.CreateUserPool(ctx, &cognitoidp.CreateUserPoolInput{PoolName: aws.String("nexvox-owned-test")})
	if err != nil || pool == nil || pool.UserPool == nil || aws.ToString(pool.UserPool.Id) == "" {
		t.Fatal("AWS Emulator did not create a fixture Cognito user pool")
	}
	poolID := pool.UserPool.Id
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err := client.DeleteUserPool(ctx, &cognitoidp.DeleteUserPoolInput{UserPoolId: poolID}); err != nil {
			t.Error("AWS Emulator did not remove the fixture Cognito user pool")
		}
	})
	if _, err := client.CreateResourceServer(ctx, &cognitoidp.CreateResourceServerInput{
		UserPoolId: poolID, Identifier: aws.String(testCognitoResource), Name: aws.String("NexVox chat test"),
		Scopes: []types.ResourceServerScopeType{{ScopeName: aws.String("chat"), ScopeDescription: aws.String("Chat for owned tests")}},
	}); err != nil {
		t.Fatal("AWS Emulator did not create the test Cognito resource scope")
	}
	app, err := client.CreateUserPoolClient(ctx, &cognitoidp.CreateUserPoolClientInput{
		UserPoolId: poolID, ClientName: aws.String("nexvox-owned-public-client"), GenerateSecret: false,
		AllowedOAuthFlowsUserPoolClient: true, AllowedOAuthFlows: []types.OAuthFlowType{types.OAuthFlowTypeCode},
		AllowedOAuthScopes: []string{"openid", testCognitoScope}, CallbackURLs: []string{testCognitoCallback},
		SupportedIdentityProviders: []string{"COGNITO"},
	})
	if err != nil || app == nil || app.UserPoolClient == nil || aws.ToString(app.UserPoolClient.ClientId) == "" {
		t.Fatal("AWS Emulator did not create a fixture Cognito app client")
	}
	clientID := aws.ToString(app.UserPoolClient.ClientId)
	domain := aws.String("nx-chat-" + strings.ToLower(rand.Text()))
	if _, err := client.CreateUserPoolDomain(ctx, &cognitoidp.CreateUserPoolDomainInput{UserPoolId: poolID, Domain: domain}); err != nil {
		t.Fatal("AWS Emulator did not create the owned Cognito hosted domain")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err := client.DeleteUserPoolDomain(ctx, &cognitoidp.DeleteUserPoolDomainInput{UserPoolId: poolID, Domain: domain}); err != nil {
			t.Error("AWS Emulator did not remove the fixture Cognito domain")
		}
	})
	return ownedEmulatorPoolUser(t, emulator, aws.ToString(poolID), clientID, "nexvox-emulated-user")
}

func ownedEmulatorPoolUser(t *testing.T, emulator *localfixture.AWSEmulator, pool, clientID, user string) *emulatorAccessToken {
	t.Helper()
	return ownedEmulatorScopedUser(t, emulator, pool, clientID, user, testCognitoScope)
}

func ownedEmulatorScopedUser(t *testing.T, emulator *localfixture.AWSEmulator, pool, clientID, user, scope string) *emulatorAccessToken {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	sdk := emulator.SDK()
	client := cognitoidp.NewFromConfig(sdk)
	poolID := aws.String(pool)
	pass := "Aa1!" + rand.Text()
	// Provision only the disposable fixture user; login itself must use the public PKCE flow.
	// 只创建临时测试用户；登录本身必须走公开客户端的 PKCE 流程。
	if _, err := client.AdminCreateUser(ctx, &cognitoidp.AdminCreateUserInput{
		UserPoolId: poolID, Username: aws.String(user), TemporaryPassword: aws.String(pass),
		MessageAction: types.MessageActionTypeSuppress,
	}); err != nil {
		t.Fatal("AWS Emulator did not create a synthetic Cognito user")
	}
	if _, err := client.AdminSetUserPassword(ctx, &cognitoidp.AdminSetUserPasswordInput{
		UserPoolId: poolID, Username: aws.String(user), Password: aws.String(pass), Permanent: true,
	}); err != nil {
		t.Fatal("AWS Emulator did not initialize the synthetic Cognito user")
	}
	issuer := "https://cognito-idp." + sdk.Region + ".amazonaws.com/" + aws.ToString(poolID)
	discovery := aws.ToString(sdk.BaseEndpoint) + "/" + aws.ToString(poolID) + "/.well-known/openid-configuration"
	grants, err := exchangeFixturePKCE(ctx, emulator, discovery, issuer, clientID, user, pass, scope)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := emulator.UserPoolJWKS(ctx, aws.ToString(poolID))
	if err != nil {
		t.Fatal(err)
	}
	const keyAge = 2 * time.Minute
	verifier, err := cognito.New(cognito.Config{
		Issuer: issuer, ClientID: clientID, RequiredScopes: []string{scope}, MaxKeyAge: keyAge,
	})
	now := time.Now()
	if err != nil || verifier.ReplaceJWKS(keys, now) != nil {
		t.Fatal("Emulated JWKS did not satisfy the Cognito verifier")
	}
	token := grants.Access
	external, err := verifier.Verify(ctx, token, now)
	if err != nil {
		t.Fatal("Emulated access token did not satisfy the Cognito verifier")
	}
	if _, err := verifier.Verify(ctx, grants.ID, now); !errors.Is(err, cognito.ErrInvalidToken) {
		t.Fatal("Cognito verifier accepted an ID token for application admission")
	}
	t.Log("Verified the unchanged AWS Emulator Cognito PKCE access token and required application scope")
	return &emulatorAccessToken{verifier: verifier, token: token, identity: external, clientID: clientID, poolID: pool, emulator: emulator}
}

type fixturePKCETokens struct {
	Access string `json:"access_token"`
	ID     string `json:"id_token"`
}

func exchangeFixturePKCE(ctx context.Context, emulator *localfixture.AWSEmulator, discovery, issuer, clientID, user, password, scope string) (fixturePKCETokens, error) {
	var zero fixturePKCETokens
	discoveryURL, err := url.Parse(discovery)
	if err != nil {
		return zero, errors.New("invalid Cognito discovery URI")
	}
	resp, err := emulator.CognitoHostedRequest(ctx, http.MethodGet, discoveryURL, nil)
	if err != nil {
		return zero, err
	}
	var doc struct {
		Issuer        string `json:"issuer"`
		Authorization string `json:"authorization_endpoint"`
		Token         string `json:"token_endpoint"`
	}
	err = json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&doc)
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || doc.Issuer != issuer {
		return zero, errors.New("owned Cognito discovery did not confirm the configured issuer")
	}
	authorize, err := url.Parse(doc.Authorization)
	if err != nil || !ownedOAuthURL(discoveryURL, authorize) || authorize.RawQuery != "" {
		return zero, errors.New("Cognito authorization endpoint is outside the owned emulator")
	}
	tokenEndpoint, err := url.Parse(doc.Token)
	if err != nil || !ownedOAuthURL(discoveryURL, tokenEndpoint) || tokenEndpoint.RawQuery != "" {
		return zero, errors.New("Cognito token endpoint is outside the owned emulator")
	}
	verifier, state := rand.Text()+rand.Text(), rand.Text()
	challenge := sha256.Sum256([]byte(verifier))
	authorize.RawQuery = url.Values{
		"response_type": {"code"}, "client_id": {clientID}, "redirect_uri": {testCognitoCallback},
		"scope": {"openid " + scope}, "state": {state}, "code_challenge_method": {"S256"},
		"code_challenge": {base64.RawURLEncoding.EncodeToString(challenge[:])},
	}.Encode()
	resp, err = emulator.CognitoHostedRequest(ctx, http.MethodGet, authorize, nil)
	if err != nil {
		return zero, err
	}
	login, err := resp.Location()
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusFound || !ownedOAuthURL(discoveryURL, login) ||
		!strings.HasSuffix(login.Path, "/login") {
		return zero, errors.New("Cognito did not redirect authorization to the owned login form")
	}
	resp, err = emulator.CognitoHostedRequest(ctx, http.MethodPost, login, url.Values{
		"username": {user}, "password": {password}, "signInSubmitButton": {"Sign in"},
	})
	if err != nil {
		return zero, err
	}
	redirect, err := resp.Location()
	_ = resp.Body.Close()
	expected, _ := url.Parse(testCognitoCallback)
	// The test reads but never follows the client callback.
	// 测试只读取客户端回调，不发起回调请求。
	if err != nil || resp.StatusCode != http.StatusFound || redirect.Scheme != expected.Scheme || redirect.Host != expected.Host ||
		redirect.Path != expected.Path || redirect.Fragment != "" || redirect.User != nil {
		return zero, errors.New("Cognito did not return to the registered callback")
	}
	query := redirect.Query()
	if len(query["state"]) != 1 || query.Get("state") != state || len(query["code"]) != 1 || query.Get("code") == "" {
		return zero, errors.New("Cognito did not return a single state-bound authorization code")
	}
	form := url.Values{
		"grant_type": {"authorization_code"}, "client_id": {clientID}, "redirect_uri": {testCognitoCallback},
		"code": {query.Get("code")}, "code_verifier": {verifier},
	}
	resp, err = emulator.CognitoHostedRequest(ctx, http.MethodPost, tokenEndpoint, form)
	if err != nil {
		return zero, err
	}
	var grants fixturePKCETokens
	err = json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&grants)
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || grants.Access == "" || grants.ID == "" {
		return zero, errors.New("Cognito did not return both tokens for a valid PKCE exchange")
	}
	resp, err = emulator.CognitoHostedRequest(ctx, http.MethodPost, tokenEndpoint, form)
	if err != nil {
		return zero, err
	}
	var replay struct {
		Error string `json:"error"`
	}
	err = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&replay)
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusBadRequest || replay.Error != "invalid_grant" {
		return zero, errors.New("Cognito did not reject a second exchange for the same code")
	}
	return grants, nil
}

func ownedOAuthURL(discovery, candidate *url.URL) bool {
	return candidate != nil && candidate.Scheme == "https" && candidate.Host == discovery.Host &&
		candidate.User == nil && candidate.Fragment == "" && candidate.Opaque == ""
}
