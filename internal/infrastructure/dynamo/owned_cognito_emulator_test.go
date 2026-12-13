package dynamo

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	cognitoidp "github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider"
	"github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider/types"

	"github.com/lqepoch/nexvox/internal/identity/cognito"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

type emulatorAccessToken struct {
	verifier *cognito.Verifier
	token    string
	identity cognito.Identity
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
	app, err := client.CreateUserPoolClient(ctx, &cognitoidp.CreateUserPoolClientInput{
		UserPoolId: poolID, ClientName: aws.String("nexvox-owned-test-client"), GenerateSecret: false,
		ExplicitAuthFlows: []types.ExplicitAuthFlowsType{types.ExplicitAuthFlowsTypeAllowAdminUserPasswordAuth},
	})
	if err != nil || app == nil || app.UserPoolClient == nil || aws.ToString(app.UserPoolClient.ClientId) == "" {
		t.Fatal("AWS Emulator did not create a fixture Cognito app client")
	}
	clientID := app.UserPoolClient.ClientId
	const user = "nexvox-emulated-user"
	pass := "Aa1!" + rand.Text()
	// Admin authentication is only a test fixture. The deployed game login is not configured here.
	// 管理员认证仅用于测试夹具；这里不配置部署后的游戏登录流程。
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
	auth, err := client.AdminInitiateAuth(ctx, &cognitoidp.AdminInitiateAuthInput{
		UserPoolId: poolID, ClientId: clientID, AuthFlow: types.AuthFlowTypeAdminUserPasswordAuth,
		AuthParameters: map[string]string{"USERNAME": user, "PASSWORD": pass},
	})
	if err != nil || auth == nil || auth.AuthenticationResult == nil || aws.ToString(auth.AuthenticationResult.AccessToken) == "" {
		t.Fatal("AWS Emulator did not issue a Cognito access token")
	}
	keys, err := emulator.UserPoolJWKS(ctx, aws.ToString(poolID))
	if err != nil {
		t.Fatal(err)
	}
	const keyAge = 2 * time.Minute
	verifier, err := cognito.New(cognito.Config{
		Issuer:   "https://cognito-idp." + sdk.Region + ".amazonaws.com/" + aws.ToString(poolID),
		ClientID: aws.ToString(clientID), MaxKeyAge: keyAge,
	})
	now := time.Now()
	if err != nil || verifier.ReplaceJWKS(keys, now) != nil {
		t.Fatal("Emulated JWKS did not satisfy the Cognito verifier")
	}
	token := aws.ToString(auth.AuthenticationResult.AccessToken)
	external, err := verifier.Verify(ctx, token, now)
	if err != nil {
		t.Fatal("Emulated access token did not satisfy the Cognito verifier")
	}
	if wrong := aws.ToString(auth.AuthenticationResult.IdToken); wrong == "" {
		t.Fatal("AWS Emulator did not issue the comparison ID token")
	} else if _, err := verifier.Verify(ctx, wrong, now); err == nil {
		t.Fatal("Cognito verifier accepted an ID token for application admission")
	}
	t.Log("Verified the unchanged AWS Emulator Cognito access token with the owned pool JWKS")
	return &emulatorAccessToken{verifier: verifier, token: token, identity: external}
}
