package dynamo

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/sessionrevocation"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/platform/protectedruntime"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

type idleAccountFixtures struct {
	first  protectedAccountFixture
	second protectedAccountFixture
}

func (f idleAccountFixtures) Authenticate(ctx context.Context, token string) (identity.Authenticated, error) {
	account, err := f.first.Authenticate(ctx, token)
	if err == nil || !errors.Is(err, identity.ErrUnauthenticated) {
		return account, err
	}
	return f.second.Authenticate(ctx, token)
}

func TestAWSEmulatorProtectedIdleRevocation(t *testing.T) {
	if os.Getenv(localfixture.AWSEmulatorDirEnv) == "" || os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires an owned AWS Emulator integration run")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	table := localfixture.Table(t, ctx, client)
	tenant, _ := channel.ParseTenantID("idle-tenant")
	world, _ := channel.ParseWorldID("idle-world")
	room, _ := channel.ParseChannelID("idle-room")
	route, _ := channel.NewWorldChannelKey(tenant, world, room)
	account, _ := identity.ParseUserID("idle-account")
	character, _ := message.ParseID("idle-character")
	issuer, _ := message.ParseID("idle-session-issuer")
	audience, _ := message.ParseID("idle-session-audience")
	actor := identity.ProtectedActor{Tenant: tenant, Account: account, Character: character, World: world, Generation: 1, Revision: 1}
	peerAccount, _ := identity.ParseUserID("idle-peer-account")
	peerCharacter, _ := message.ParseID("idle-peer-character")
	peerActor := identity.ProtectedActor{Tenant: tenant, Account: peerAccount, Character: peerCharacter, World: world, Generation: 3, Revision: 2}
	for _, bound := range []identity.ProtectedActor{actor, peerActor} {
		key := protectedBindingKey(tenant, bound.Account)
		row := protectedActorItem(bound)
		row["pk"], row["sk"], row["schema"] = key["pk"], key["sk"], protectedS(bindingSchema)
		row["active"], row["valid_ns"] = &types.AttributeValueMemberBOOL{Value: true}, protectedInt(time.Now().Add(time.Minute).UnixNano())
		if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: row}); err != nil {
			t.Fatal("could not provision the owned generation rows")
		}
	}
	authority, err := NewSessionAuthority(table, client)
	if err != nil {
		t.Fatal(err)
	}
	revocations, err := NewLocalProtectedRevocationOwner(table, client, actor, sessionrevocation.Config{
		AuthorityTimeout: time.Second, ReconcileTimeout: time.Second,
		Registry: sessionregistry.Config{
			GlobalLimit: 2, PerUserLimit: 2, ConcurrentNotify: 1, Timeout: time.Second,
			RetryDelay: time.Second, Now: time.Now,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	verifier, signed := signedProtectedCredential(t)
	peerVerifier, peerSigned := signedProtectedCredential(t)
	cert, trust := ownedProtectedTLS(t)
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hostCtx, stopHost := context.WithCancel(ctx)
	defer stopHost()
	host, err := protectedruntime.Start(hostCtx, listener, protectedruntime.Config{
		Accounts: idleAccountFixtures{
			first: protectedAccountFixture{verifier, tenant, account}, second: protectedAccountFixture{peerVerifier, tenant, peerAccount},
		}, Sessions: authority, LocalRevocations: revocations,
		Session: identity.SessionConfig{Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: 30 * time.Second, Timeout: time.Second},
		Authorize: func(_ context.Context, subject identity.ProtectedActor, requested channel.WorldChannelKey) error {
			if (subject != actor && subject != peerActor) || requested != route {
				return identity.ErrUnauthenticated
			}
			return nil
		},
		Certificate: cert, Exchange: 2 * time.Second, ReadHeader: time.Second, ReadRequest: 2 * time.Second,
		Write: 3 * time.Second, Idle: 3 * time.Second, Drain: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopHost()
		if err := host.Wait(); err != nil {
			t.Error(err)
		}
	})
	address := host.Addr().String()
	dialOwned := func(ctx context.Context, network, target string) (net.Conn, error) {
		if network != "tcp" || target != address {
			return nil, errors.New("refused a non-owned connection")
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp4", address)
	}
	tlsClient := &tls.Config{RootCAs: trust, MinVersion: tls.VersionTLS13}
	transport := &http.Transport{TLSClientConfig: tlsClient, DialContext: dialOwned}
	t.Cleanup(transport.CloseIdleConnections)
	web := &http.Client{Transport: transport, Timeout: 4 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	issue := func(credential string, activeCharacter message.ID) string {
		t.Helper()
		body, err := json.Marshal(map[string]string{"characterId": activeCharacter.String()})
		if err != nil {
			t.Fatal(err)
		}
		exchange, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+address+httpapi.ProtectedExchangePath, strings.NewReader(string(body)))
		if err != nil {
			t.Fatal(err)
		}
		exchange.Header.Set("Authorization", "Bearer "+credential)
		exchange.Header.Set("Content-Type", "application/json")
		response, err := web.Do(exchange)
		if err != nil {
			t.Fatal("failed the owned HTTPS session exchange", err)
		}
		defer response.Body.Close()
		var grant struct {
			Token string `json:"sessionToken"`
		}
		if err := json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&grant); err != nil ||
			grant.Token == "" || response.StatusCode != http.StatusCreated {
			t.Fatal("the owned HTTPS exchange did not issue a protected session")
		}
		return grant.Token
	}
	token, peerToken := issue(signed, character), issue(peerSigned, peerCharacter)
	dialer := websocket.Dialer{HandshakeTimeout: time.Second, Subprotocols: []string{"centrifuge-json"},
		TLSClientConfig: tlsClient, NetDialContext: dialOwned}
	open := func() *websocket.Conn {
		t.Helper()
		socket, _, err := dialer.DialContext(ctx, "wss://"+address+"/connection/websocket", nil)
		if err != nil {
			t.Fatal("could not open the owned WebSocket", err)
		}
		t.Cleanup(func() { _ = socket.Close() })
		if socket.SetReadDeadline(time.Now().Add(5*time.Second)) != nil || socket.SetWriteDeadline(time.Now().Add(3*time.Second)) != nil {
			t.Fatal("could not bound the protected WebSocket")
		}
		return socket
	}
	socket, peer := open(), open()
	command := func(socket *websocket.Conn, c *protocol.Command) *protocol.Reply {
		t.Helper()
		data, err := protocol.NewJSONCommandEncoder().Encode(c)
		if err != nil || socket.WriteMessage(websocket.TextMessage, data) != nil {
			t.Fatal("could not send native protected command")
		}
		kind, frame, err := socket.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			t.Fatal("protected WebSocket did not return its expected frame")
		}
		result, err := protocol.NewJSONReplyDecoder(frame).Decode()
		if err != nil || result == nil || result.Id != c.Id || result.Error != nil {
			t.Fatal("protected command was not admitted")
		}
		return result
	}
	topic, err := adapter.WorldTopic(route)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		socket *websocket.Conn
		token  string
	}{{socket, token}, {peer, peerToken}} {
		if command(c.socket, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: c.token}}).Connect == nil {
			t.Fatal("verified connection did not return a connect receipt")
		}
		if command(c.socket, &protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topic}}).Subscribe == nil {
			t.Fatal("verified connection did not subscribe before becoming idle")
		}
	}
	if state := revocations.Registry().Stats(); state.Occupancy != 2 || state.Reserved != 0 {
		t.Fatal("both physical connections were not fully registered")
	}
	peerPrincipal, _ := sessionregistry.NewPrincipal(tenant, peerAccount.String())
	blocked, err := revocations.Revoke(ctx, peerPrincipal, peerActor.Generation-1)
	if !errors.Is(err, sessionrevocation.ErrUnconfirmed) || blocked.Evidence != sessionrevocation.NoEvidence || blocked.Generation != 0 {
		t.Fatal("tenant reading broadened writer scope or disclosed peer generation", err)
	}

	// Leave the subscribed socket idle: no new command can trigger revalidation.
	// 保持已订阅连接空闲：不发送任何会触发重新校验的新命令。
	principal, _ := sessionregistry.NewPrincipal(tenant, account.String())
	result, err := revocations.Revoke(ctx, principal, actor.Generation)
	if (err != nil && !errors.Is(err, sessionrevocation.ErrLocalPending)) ||
		result.Evidence != sessionrevocation.AdvancedByThisCall || result.Generation != actor.Generation+1 ||
		result.Details.Notified != 1 || result.Details.Failed != 0 {
		t.Fatal("durable revocation did not notify the registered local connection", err)
	}
	for {
		_, _, err := socket.ReadMessage()
		if err == nil {
			continue
		}
		var closed *websocket.CloseError
		if !errors.As(err, &closed) || closed.Code != int(upstream.DisconnectInvalidToken.Code) {
			t.Fatal("the idle socket did not observe a terminal invalid-token close", err)
		}
		break
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for revocations.Registry().Stats().Occupancy != 1 {
		select {
		case <-ctx.Done():
			t.Fatal("the physical close did not release registry capacity")
		case <-ticker.C:
		}
	}
	if peer.SetReadDeadline(time.Now().Add(3*time.Second)) != nil || peer.SetWriteDeadline(time.Now().Add(3*time.Second)) != nil {
		t.Fatal("could not bound the unaffected peer WebSocket")
	}
	if command(peer, &protocol.Command{Id: 3, Unsubscribe: &protocol.UnsubscribeRequest{Channel: topic}}).Unsubscribe == nil ||
		command(peer, &protocol.Command{Id: 4, Subscribe: &protocol.SubscribeRequest{Channel: topic}}).Subscribe == nil {
		t.Fatal("the unrelated account did not remain connected and authorized")
	}
	if err := peer.Close(); err != nil {
		t.Fatal("could not close the remaining peer WebSocket")
	}
	for revocations.Registry().Stats().Occupancy != 0 {
		select {
		case <-ctx.Done():
			t.Fatal("normal peer close did not release registry capacity")
		case <-ticker.C:
		}
	}
	t.Log("DynamoDB revocation closed the target idle WebSocket and preserved its same-tenant peer")
}
