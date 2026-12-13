package dynamo

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

func TestAWSEmulatorProtectedSelfConnectionsAcrossNativeNodes(t *testing.T) {
	binary := os.Getenv("NEXVOX_PROTECTED_COMMAND")
	valkeyBinary := os.Getenv("NEXVOX_DYNAMO_VALKEY_SERVER")
	if binary == "" || valkeyBinary == "" || os.Getenv(localfixture.AWSEmulatorDirEnv) == "" || runtime.GOOS == "windows" {
		t.Skip("requires owned signed AWS Emulator, TLS Valkey and the built native command")
	}
	if !filepath.IsAbs(binary) {
		t.Fatal("expected the pinned owned executable")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 42*time.Second)
	defer cancel()
	player := ownedEmulatorAccessToken(t)
	other := ownedEmulatorPoolUser(t, player.emulator, player.poolID, player.clientID, "independent-connection-owner")
	db, release, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(release)
	authority, directory := localfixture.Table(t, ctx, db), localfixture.Table(t, ctx, db)
	tenant, _ := channel.ParseTenantID("connections-tenant")
	world, _ := channel.ParseWorldID("connections-world")
	room, _ := channel.ParseChannelID("connections-room")
	route, _ := channel.NewWorldChannelKey(tenant, world, room)
	expires := protectedInt(time.Now().Add(2 * time.Minute).UnixNano())
	active := &types.AttributeValueMemberBOOL{Value: true}
	seed := func(token *emulatorAccessToken, accountName, characterName string) {
		t.Helper()
		account, _ := identity.ParseUserID(accountName)
		character, _ := message.ParseID(characterName)
		actor := identity.ProtectedActor{Tenant: tenant, World: world, Account: account, Character: character, Generation: 1, Revision: 1}
		key := protectedBindingKey(tenant, account)
		row := protectedActorItem(actor)
		row["pk"], row["sk"], row["schema"], row["active"], row["valid_ns"] =
			key["pk"], key["sk"], str(bindingSchema), active, expires
		sub := identity.IssuerSubject{Issuer: token.identity.Issuer, Subject: token.identity.Subject}
		mapping := cognitoBindingKey(sub)
		binding := map[string]types.AttributeValue{"pk": mapping["pk"], "sk": mapping["sk"], "schema": str(cognitoBindingSchema),
			"issuer": str(sub.Issuer), "subject": str(sub.Subject), "tenant": str(tenant.String()), "account": str(accountName),
			"active": active, "valid_ns": expires}
		for tbl, record := range map[string]map[string]types.AttributeValue{authority: row, directory: binding} {
			if _, err := db.PutItem(ctx, &dynamodb.PutItemInput{TableName: &tbl, Item: record}); err != nil {
				t.Fatal(err)
			}
		}
	}
	seed(player, "own-connection-account", "own-connection-character")
	seed(other, "other-connection-account", "other-connection-character")
	grant, err := NewProtectedWorldGrantOwner(authority, route, WorldGrantSubscribe, db)
	if err != nil {
		t.Fatal(err)
	}
	if rev, err := grant.Set(ctx, 0, true); err != nil || rev != 1 {
		t.Fatal("could not seed owned channel authority", err)
	}
	topic, _ := worldruntime.AudienceTopic(route, 1)
	broker := launchOwnedProtectedClaimBroker(t, ctx, valkeyBinary)
	cert, trust := ownedProtectedTLS(t)
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	config := map[string]any{
		"world_role": "gateway-v1", "emulator_directory": os.Getenv(localfixture.AWSEmulatorDirEnv), "listen": "127.0.0.1:0",
		"tenant": tenant.String(), "world": world.String(), "channel": room.String(), "authority_table": authority,
		"directory_table": directory, "pool": player.poolID, "client_id": player.clientID, "scope": testCognitoScope,
		"certificate_pem": string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]})),
		"private_key_pem": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})),
		"broker_endpoint": broker.endpoint, "broker_ca_pem": broker.ca, "broker_namespace": "protected-world-self-connections",
		"broker_username": "default", "broker_password": broker.password,
	}
	_, addressA, _ := startOwnedNativeFixture(t, ctx, binary, config)
	cmdB, addressB, _ := startOwnedNativeFixture(t, ctx, binary, config)
	tlsConfig := &tls.Config{RootCAs: trust, MinVersion: tls.VersionTLS13}
	dial := func(call context.Context, network, target string) (net.Conn, error) {
		if network != "tcp" || target != addressA && target != addressB {
			return nil, errors.New("non-owned test destination")
		}
		return (&net.Dialer{}).DialContext(call, "tcp4", target)
	}
	transport := &http.Transport{TLSClientConfig: tlsConfig, DialContext: dial}
	t.Cleanup(transport.CloseIdleConnections)
	httpClient := &http.Client{Transport: transport, Timeout: 3 * time.Second}
	do := func(address, method, path, bearer, body string) (int, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, "https://"+address+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+bearer)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		r, err := httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		out, err := io.ReadAll(io.LimitReader(r.Body, 8192))
		if err != nil {
			t.Fatal(err)
		}
		return r.StatusCode, out
	}
	exchange := func(external *emulatorAccessToken, character string) string {
		t.Helper()
		status, out := do(addressA, http.MethodPost, httpapi.ProtectedExchangePath, external.token, `{"characterId":"`+character+`"}`)
		var session struct {
			SessionToken string `json:"sessionToken"`
		}
		if status != 201 || json.Unmarshal(out, &session) != nil || session.SessionToken == "" {
			t.Fatalf("formal session exchange was not issued: status %d", status)
		}
		return session.SessionToken
	}
	bearer := exchange(player, "own-connection-character")
	foreignBearer := exchange(other, "other-connection-character")
	dialer := websocket.Dialer{TLSClientConfig: tlsConfig, NetDialContext: dial, Subprotocols: []string{"centrifuge-json"}}
	command := func(ws *websocket.Conn, x *protocol.Command) *protocol.Reply {
		t.Helper()
		raw, err := protocol.NewJSONCommandEncoder().Encode(x)
		if err != nil || ws.WriteMessage(websocket.TextMessage, raw) != nil {
			t.Fatal("could not send the native command")
		}
		_ = ws.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, raw, err = ws.ReadMessage()
		if err != nil {
			t.Fatal("could not read the native command reply", err)
		}
		reply, err := protocol.NewJSONReplyDecoder(raw).Decode()
		if err != nil || reply == nil || reply.Id != x.Id || reply.Error != nil {
			t.Fatal("native socket command was not admitted")
		}
		return reply
	}
	open := func(address, credential string) (*websocket.Conn, string) {
		t.Helper()
		ws, _, err := dialer.DialContext(ctx, "wss://"+address+"/connection/websocket", nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ws.Close() })
		conn := command(ws, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: credential}}).Connect
		var data struct {
			Ref string `json:"selfConnectionRef"`
		}
		if conn == nil || json.Unmarshal(conn.Data, &data) != nil || !sessionregistry.ValidConnectionReference(data.Ref) || data.Ref == conn.Client {
			t.Fatal("protected native connect did not expose the exact opaque self reference")
		}
		return ws, data.Ref
	}
	socketA, handleA := open(addressA, bearer)
	_, handleOther := open(addressB, foreignBearer)
	socketB, handleB := open(addressB, bearer)
	if handleA == handleB || handleA == handleOther || handleB == handleOther {
		t.Fatal("distinct native sockets shared a reference")
	}
	type response struct {
		Entries []sessionregistry.ConnectionView `json:"connections"`
		Next    string                           `json:"next"`
		Partial bool                             `json:"partial"`
		Scope   string                           `json:"scope"`
	}
	list := func(address, path, credential string) response {
		t.Helper()
		status, raw := do(address, http.MethodGet, path, credential, "")
		var page response
		if status != 200 || json.Unmarshal(raw, &page) != nil || page.Entries == nil || page.Scope != "observed-chat-nodes" {
			t.Fatalf("inventory did not produce a page: status=%d", status)
		}
		return page
	}
	has := func(page response, ref string) bool {
		for _, entry := range page.Entries {
			if entry.Reference == ref && !entry.ConnectedAt.IsZero() {
				return true
			}
		}
		return false
	}
	wait := func(condition func() bool) {
		t.Helper()
		deadline := time.Now().Add(7 * time.Second)
		for time.Now().Before(deadline) {
			if condition() {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(80 * time.Millisecond):
			}
		}
		t.Fatal("observed native node inventory did not stabilize")
	}
	wait(func() bool {
		p := list(addressA, httpapi.SelfConnectionsPath, bearer)
		return !p.Partial && len(p.Entries) == 2 && has(p, handleA) && has(p, handleB)
	})
	p1 := list(addressA, httpapi.SelfConnectionsPath+"?pageSize=1", bearer)
	if p1.Partial || len(p1.Entries) != 1 || p1.Entries[0].Reference != p1.Next {
		t.Fatal("inventory did not offer a stable continuation")
	}
	p2 := list(addressB, httpapi.SelfConnectionsPath+"?pageSize=1&after="+url.QueryEscape(p1.Next), bearer)
	if p2.Partial || len(p2.Entries) != 1 || p2.Next != "" || p2.Entries[0].Reference <= p1.Next {
		t.Fatal("cursor could not resume on the other physical node")
	}
	disconn := func(ref string) string { return httpapi.SelfConnectionsPath + "/" + ref + "/disconnect" }
	if status, _ := do(addressA, http.MethodPost, disconn(handleB), foreignBearer, ""); status != 404 {
		t.Fatalf("foreign account was not concealed: %d", status)
	}
	if status, _ := do(addressA, http.MethodPost, disconn(handleOther), bearer, ""); status != 404 {
		t.Fatalf("caller reached another account's socket: %d", status)
	}
	if status, _ := do(addressA, http.MethodGet, httpapi.SelfConnectionsPath, player.token, ""); status != 401 {
		t.Fatalf("raw Cognito bearer could access the connection inventory: %d", status)
	}
	if entry := os.Getenv("NEXVOX_SELF_CONNECTION_SDK_ENTRY"); entry != "" {
		runFormalSelfConnectionSDK(t, ctx, entry, cert.Certificate[0], addressA, bearer, handleB, handleA)
	} else if status, raw := do(addressA, http.MethodPost, disconn(handleB), bearer, ""); status != 202 || !bytes.Contains(raw, []byte(`"accepted":true`)) {
		t.Fatalf("formal targeted disconnect was not accepted by its remote owner: %d", status)
	}
	_ = socketB.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, _, err = socketB.ReadMessage()
	var closed *websocket.CloseError
	if !errors.As(err, &closed) || closed.Code != 3503 {
		t.Fatalf("remote target did not close with the native no-reconnect code: %v", err)
	}
	wait(func() bool {
		p := list(addressA, httpapi.SelfConnectionsPath, bearer)
		return !p.Partial && len(p.Entries) == 1 && has(p, handleA)
	})
	if reply := command(socketA, &protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topic}}); reply.Subscribe == nil {
		t.Fatal("the surviving connection lost its independent native admission")
	}
	if err := cmdB.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmdB.Wait()
	wait(func() bool {
		p := list(addressA, httpapi.SelfConnectionsPath, bearer)
		return p.Partial && p.Next == "" && len(p.Entries) == 1 && has(p, handleA)
	})
	own, _ := identity.ParseUserID("own-connection-account")
	character, _ := message.ParseID("own-connection-character")
	revoking, err := NewProtectedGeneration(authority, db, identity.ProtectedActor{
		Tenant: tenant, Account: own, Character: character, World: world, Generation: 1, Revision: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	principal, _ := sessionregistry.NewPrincipal(tenant, own.String())
	if current, err := revoking.CompareAndAdvance(ctx, principal, 1); err != nil || current != 2 {
		t.Fatal("could not advance the fixture's authoritative generation", err)
	}
	if status, _ := do(addressA, http.MethodGet, httpapi.SelfConnectionsPath, bearer, ""); status != 401 {
		t.Fatalf("stale session read protected inventory: %d", status)
	}
	if status, _ := do(addressA, http.MethodPost, disconn(handleA), bearer, ""); status != 401 {
		t.Fatalf("stale session controlled a connection: %d", status)
	}
	t.Log("Two signed formal gateways listed both own native chat connections, closed only the remote selection, and marked the missing node partial")
	t.Log("The formal connection API denied both reads and disconnect commands after the caller generation advanced")
}

func runFormalSelfConnectionSDK(t *testing.T, ctx context.Context, entry string, ownedCA []byte, address, bearer, target, survivor string) {
	t.Helper()
	runFormalSDK(t, ctx, entry, os.Getenv("NEXVOX_SELF_CONNECTION_SDK_NODE"), ownedCA, map[string]string{
		"origin": "https://" + address, "bearer": bearer, "target": target, "survivor": survivor,
	}, "The real TypeScript SDK listed the owned sockets and requested targeted closure")
}

func runFormalSDK(t *testing.T, ctx context.Context, entry, node string, ownedCA []byte, inputs map[string]string, expected string) {
	t.Helper()
	runFormalSDKWithBudget(t, ctx, entry, node, ownedCA, inputs, expected, 4*time.Second)
}

func runFormalSDKWithBudget(t *testing.T, ctx context.Context, entry, node string, ownedCA []byte, inputs map[string]string, expected string, budget time.Duration) {
	t.Helper()
	if !filepath.IsAbs(entry) || !filepath.IsAbs(node) {
		t.Fatal("expected absolute owned Node and compiled SDK paths")
	}
	root := t.TempDir()
	trust := filepath.Join(root, "owned-loopback.pem")
	if err := os.WriteFile(trust, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ownedCA}), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := json.Marshal(inputs)
	if err != nil {
		t.Fatal(err)
	}
	bounded, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	cmd := exec.CommandContext(bounded, node, entry)
	cmd.Dir, cmd.Env, cmd.Stdin = root, []string{"HOME=" + root, "NODE_EXTRA_CA_CERTS=" + trust}, bytes.NewReader(cfg)
	out, err := cmd.Output()
	if err != nil || string(out) != expected+"\n" {
		t.Fatal("real TypeScript SDK did not complete the owned formal API flow")
	}
	t.Log(string(bytes.TrimSpace(out)))
}
