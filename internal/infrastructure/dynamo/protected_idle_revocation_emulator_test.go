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
	key := protectedBindingKey(tenant, account)
	row := protectedActorItem(actor)
	row["pk"], row["sk"], row["schema"] = key["pk"], key["sk"], protectedS(bindingSchema)
	row["active"], row["valid_ns"] = &types.AttributeValueMemberBOOL{Value: true}, protectedInt(time.Now().Add(time.Minute).UnixNano())
	if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: row}); err != nil {
		t.Fatal("could not provision the owned generation row")
	}
	authority, err := NewSessionAuthority(table, client)
	if err != nil {
		t.Fatal(err)
	}
	generation, err := NewProtectedGeneration(table, client, actor)
	if err != nil {
		t.Fatal(err)
	}
	revocations, err := sessionrevocation.New(generation, sessionrevocation.Config{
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
	cert, trust := ownedProtectedTLS(t)
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hostCtx, stopHost := context.WithCancel(ctx)
	defer stopHost()
	host, err := protectedruntime.Start(hostCtx, listener, protectedruntime.Config{
		Accounts: protectedAccountFixture{verifier, tenant, account}, Sessions: authority, LocalRevocations: revocations,
		Session: identity.SessionConfig{Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: 30 * time.Second, Timeout: time.Second},
		Authorize: func(_ context.Context, subject identity.ProtectedActor, requested channel.WorldChannelKey) error {
			if subject != actor || requested != route {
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
	exchange, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+address+httpapi.ProtectedExchangePath, strings.NewReader(`{"characterId":"idle-character"}`))
	if err != nil {
		t.Fatal(err)
	}
	exchange.Header.Set("Authorization", "Bearer "+signed)
	exchange.Header.Set("Content-Type", "application/json")
	response, err := web.Do(exchange)
	if err != nil {
		t.Fatal("failed the owned HTTPS session exchange", err)
	}
	defer response.Body.Close()
	var grant struct {
		Token string `json:"sessionToken"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&grant); err != nil || grant.Token == "" || response.StatusCode != http.StatusCreated {
		t.Fatal("the owned HTTPS exchange did not issue a protected session")
	}
	dialer := websocket.Dialer{HandshakeTimeout: time.Second, Subprotocols: []string{"centrifuge-json"},
		TLSClientConfig: tlsClient, NetDialContext: dialOwned}
	socket, _, err := dialer.DialContext(ctx, "wss://"+address+"/connection/websocket", nil)
	if err != nil {
		t.Fatal("could not open the owned WebSocket", err)
	}
	defer socket.Close()
	if socket.SetReadDeadline(time.Now().Add(5*time.Second)) != nil || socket.SetWriteDeadline(time.Now().Add(3*time.Second)) != nil {
		t.Fatal("could not bound the protected WebSocket")
	}
	command := func(c *protocol.Command) *protocol.Reply {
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
	if command(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: grant.Token}}).Connect == nil {
		t.Fatal("verified connection did not return a connect receipt")
	}
	topic, err := adapter.WorldTopic(route)
	if err != nil {
		t.Fatal(err)
	}
	if command(&protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topic}}).Subscribe == nil {
		t.Fatal("verified connection did not subscribe before becoming idle")
	}
	if state := revocations.Registry().Stats(); state.Occupancy != 1 || state.Reserved != 0 {
		t.Fatal("the physical connection was not fully registered")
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
	for revocations.Registry().Stats().Occupancy != 0 {
		select {
		case <-ctx.Done():
			t.Fatal("the physical close did not release registry capacity")
		case <-ticker.C:
		}
	}
	t.Log("DynamoDB generation revocation physically closed a subscribed idle WebSocket")
}
