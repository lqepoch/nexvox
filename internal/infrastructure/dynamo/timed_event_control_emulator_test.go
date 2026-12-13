package dynamo

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	cognitoidp "github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider"
	"github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

type ownedMachineKeys struct {
	emulator *localfixture.AWSEmulator
	pool     string
	issuer   string
}

func (s ownedMachineKeys) CognitoJWKS(ctx context.Context, issuer string) ([]byte, error) {
	if issuer != s.issuer {
		return nil, identity.ErrUnauthenticated
	}
	return s.emulator.UserPoolJWKS(ctx, s.pool)
}

const ownedMachineResource = "nexvox-event-control"
const ownedMachineScope = ownedMachineResource + "/manage"

func ownedEventMachineClient(t *testing.T, ctx context.Context, player *emulatorAccessToken) (string, string) {
	t.Helper()

	sdk := player.emulator.SDK()
	client := cognitoidp.NewFromConfig(sdk)
	if _, err := client.CreateResourceServer(ctx, &cognitoidp.CreateResourceServerInput{
		UserPoolId: &player.poolID, Identifier: aws.String(ownedMachineResource), Name: aws.String("Owned event control"),
		Scopes: []types.ResourceServerScopeType{{ScopeName: aws.String("manage"), ScopeDescription: aws.String("Own synthetic event management")}},
	}); err != nil {
		t.Fatal("owned control resource scope was not created")
	}
	app, err := client.CreateUserPoolClient(ctx, &cognitoidp.CreateUserPoolClientInput{
		UserPoolId: &player.poolID, ClientName: aws.String("owned-event-control"),
		GenerateSecret: true, AllowedOAuthFlowsUserPoolClient: true,
		AllowedOAuthFlows: []types.OAuthFlowType{types.OAuthFlowTypeClientCredentials}, AllowedOAuthScopes: []string{ownedMachineScope},
	})
	if err != nil || app == nil || app.UserPoolClient == nil || aws.ToString(app.UserPoolClient.ClientId) == "" || aws.ToString(app.UserPoolClient.ClientSecret) == "" {
		t.Fatal("emulator did not provision the dedicated machine client")
	}
	id, secret := aws.ToString(app.UserPoolClient.ClientId), aws.ToString(app.UserPoolClient.ClientSecret)
	discovery, err := url.Parse(aws.ToString(sdk.BaseEndpoint) + "/" + player.poolID + "/.well-known/openid-configuration")
	if err != nil {
		t.Fatal("invalid owned discovery URI")
	}
	resp, err := player.emulator.CognitoHostedRequest(ctx, http.MethodGet, discovery, nil)
	if err != nil {
		t.Fatal("did not resolve owned OAuth discovery")
	}
	var doc struct {
		Issuer string `json:"issuer"`
		Token  string `json:"token_endpoint"`
	}
	decoded := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&doc)
	_ = resp.Body.Close()
	endpoint, parseErr := url.Parse(doc.Token)
	if resp.StatusCode != http.StatusOK || decoded != nil || parseErr != nil || doc.Issuer != player.identity.Issuer || !ownedOAuthURL(discovery, endpoint) || endpoint.RawQuery != "" {
		t.Fatal("did not verify exact emulated issuer and loopback token endpoint")
	}
	resp, err = player.emulator.CognitoHostedRequest(ctx, http.MethodPost, endpoint, url.Values{
		"grant_type": {"client_credentials"}, "client_id": {id}, "client_secret": {secret}, "scope": {ownedMachineScope},
	})
	if err != nil {
		t.Fatal("owned workload token request could not complete")
	}
	var granted struct {
		Access string `json:"access_token"`
		ID     string `json:"id_token"`
	}
	decodeErr := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&granted)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || decodeErr != nil || granted.Access == "" || granted.ID != "" {
		t.Fatalf("machine OAuth token not issued (status %d)", resp.StatusCode)
	}
	return id, granted.Access
}

func TestAWSEmulatorTimedEventControlWorkload(t *testing.T) {
	if os.Getenv(localfixture.AWSEmulatorDirEnv) == "" {
		t.Skip("requires the signed owned AWS Emulator")
	}
	player := ownedEmulatorAccessToken(t)
	ctx, stop := context.WithTimeout(t.Context(), 18*time.Second)
	defer stop()
	id, token := ownedEventMachineClient(t, ctx, player)

	tenant, _ := channel.ParseTenantID("timed-event-tenant")
	world, _ := channel.ParseWorldID("timed-event-world")
	worldScope, _ := channel.NewWorldScope(tenant, world)
	owner, _ := message.ParseID("timed-event-workload")
	auth, err := identity.StartCognitoWorkloadLocal(ctx, identity.CognitoWorkloadConfig{
		Cognito:        cognito.Config{Issuer: player.identity.Issuer, ClientID: id, RequiredScopes: []string{ownedMachineScope}, MaxKeyAge: 2 * time.Minute},
		PlayerClientID: player.clientID, Service: owner, Scope: worldScope, RefreshEvery: time.Second,
		RefreshTimeout: 500 * time.Millisecond, VerifyTimeout: time.Second,
	}, ownedMachineKeys{emulator: player.emulator, pool: player.poolID, issuer: player.identity.Issuer})
	if err != nil {
		t.Fatal("could not start the shared machine verification lifecycle", err)
	}
	defer func() {
		drain, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = auth.Close(drain)
	}()
	proof, err := auth.Authenticate(ctx, token)
	if err != nil {
		t.Fatal("emulated machine client did not obtain exact workload identity", err)
	}
	if _, err := auth.Authenticate(ctx, player.token); !errors.Is(err, identity.ErrUnauthenticated) {
		t.Fatal("player token crossed into workload authentication")
	}

	db := dynamodb.NewFromConfig(player.emulator.SDK())
	table := localfixture.Table(t, ctx, db)
	control, err := NewTimedEventControl(db, table, worldScope, owner, 1)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	retry, _ := message.ParseID("event-create-retry")
	request := TimedEventCreate{Retry: retry, Label: "Night market", OpensAt: now, ExpiresAt: now.Add(time.Minute)}
	if _, err := control.Create(ctx, proof, request); !errors.Is(err, identity.ErrUnauthenticated) {
		t.Fatal("authenticated machine created a channel without an authoritative writer grant", err)
	}
	row := timedEventWriterKey(worldScope, owner)
	for key, value := range control.writerAttributes() {
		row[key] = value
	}
	if _, err := db.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: row}); err != nil {
		t.Fatal("owned writer grant was not provisioned", err)
	}
	first, err := control.Create(ctx, proof, request)
	if err != nil || first.Definition.Revision() != 1 {
		t.Fatal("authorized timed definition was not persisted", err)
	}
	replayed, err := control.Create(ctx, proof, request)
	if err != nil || replayed != first {
		t.Fatal("exact retry changed its event identity or content", err)
	}
	conflicting := request
	conflicting.Label = "Different label"
	if _, err := control.Create(ctx, proof, conflicting); !errors.Is(err, ErrTimedEventConflict) {
		t.Fatal("changed request reused the first exact retry", err)
	}
	if _, err := control.Archive(ctx, proof, first.Definition.Key(), 2); !errors.Is(err, ErrTimedEventConflict) {
		t.Fatal("archive ignored its exact expected version", err)
	}
	archived, err := control.Archive(ctx, proof, first.Definition.Key(), 1)
	if err != nil || archived.Definition.Lifecycle() != channel.ChannelArchived || archived.Definition.Revision() != 2 {
		t.Fatal("archive did not retain the exact immutable definition", err)
	}
	persisted, err := control.Get(ctx, proof, first.Definition.Key())
	if err != nil || persisted != archived {
		t.Fatal("archived definition no longer had its exact durable identity", err)
	}
	reqNew := request
	reqNew.Retry, _ = message.ParseID("event-create-again")
	fresh, err := control.Create(ctx, proof, reqNew)
	if err != nil || fresh.Label != first.Label || fresh.Definition.Key() == first.Definition.Key() || fresh.Definition.Revision() != 1 {
		t.Fatal("reusing a label did not create a fresh identity", err)
	}
	row["epoch"] = protectedUint(2)
	if _, err := db.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: row}); err != nil {
		t.Fatal("owned writer grant epoch could not be rotated", err)
	}
	if _, err := control.Create(ctx, proof, request); !errors.Is(err, identity.ErrUnauthenticated) {
		t.Fatal("rotated writer's stale retry returned a result", err)
	}
	t.Log("Verified dedicated signed machine authority, immutable create and replay, archive CAS, fresh route on label reuse, and grant revocation")
}

func verifyFormalTimedEventControl(t *testing.T, post func(string, string, string, string, int) map[string]any, player, machine string) {
	t.Helper()
	now := time.Now().UTC()
	request := map[string]string{
		"retryKey": "formal-timed-event-create", "label": "Owned event",
		"opensAt": now.Format(time.RFC3339Nano), "expiresAt": now.Add(time.Minute).Format(time.RFC3339Nano),
	}
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	const path = "/v1/control/chat/events"
	post(path, player, "", string(body), http.StatusUnauthorized)
	result := post(path, machine, "", string(body), http.StatusOK)
	id, ok := result["eventId"].(string)
	if !ok || id == "" || result["revision"] != "1" || result["lifecycle"] != "active" || result["label"] != request["label"] {
		t.Fatal("formal API did not return the exact workload-created event")
	}
	retry := post(path, machine, "", string(body), http.StatusOK)
	if retry["eventId"] != id {
		t.Fatal("formal API mutated the identity on an exact creation retry")
	}
	post(path+"/"+id+"/archive", machine, "", `{"expectedRevision":"2"}`, http.StatusConflict)
	archived := post(path+"/"+id+"/archive", machine, "", `{"expectedRevision":"1"}`, http.StatusOK)
	if archived["eventId"] != id || archived["revision"] != "2" || archived["lifecycle"] != "archived" {
		t.Fatal("formal API did not archive the authorized definition at the exact revision")
	}
	t.Log("Formal TLS executable rejected player control and served authorized machine create, replay, conflict and archive")
}
