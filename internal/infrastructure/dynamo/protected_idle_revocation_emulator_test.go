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
	"sync/atomic"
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

type leaseHoldReadKey struct{}

type scopedLeaseReadOutage struct {
	SessionAuthorityClient
	partition string
	offline   atomic.Bool
	failures  atomic.Int32
	entered   chan struct{}
}

func (o *scopedLeaseReadOutage) GetItem(ctx context.Context, input *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	if o.offline.Load() && protectedText(input.Key["pk"]) == o.partition {
		o.failures.Add(1)
		if ctx.Value(leaseHoldReadKey{}) != nil {
			close(o.entered)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return nil, errors.New("owned generation read unavailable")
	}
	return o.SessionAuthorityClient.GetItem(ctx, input, opts...)
}

func TestAWSEmulatorProtectedIdleRevocation(t *testing.T) {
	t.Run("stream-notice", func(t *testing.T) { verifyProtectedIdleRevocation(t, true, false) })
	t.Run("no-notice-periodic-recheck", func(t *testing.T) { verifyProtectedIdleRevocation(t, false, false) })
	t.Run("authority-read-outage", func(t *testing.T) { verifyProtectedIdleRevocation(t, false, true) })
}

func verifyProtectedIdleRevocation(t *testing.T, withStream, withOutage bool) {
	t.Helper()
	if os.Getenv(localfixture.AWSEmulatorDirEnv) == "" || os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires an owned AWS Emulator integration run")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	var table string
	if withStream {
		table = localfixture.TableWithGenerationStream(t, ctx, client)
	} else {
		table = localfixture.Table(t, ctx, client)
	}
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
	revocationConfig := sessionrevocation.Config{
		AuthorityTimeout: time.Second, ReconcileTimeout: time.Second,
		Registry: sessionregistry.Config{
			GlobalLimit: 2, PerUserLimit: 2, ConcurrentNotify: 1, Timeout: time.Second,
			RetryDelay: time.Second, Now: time.Now,
		},
	}
	revocations, err := NewLocalProtectedRevocationOwner(table, client, actor, revocationConfig)
	if err != nil {
		t.Fatal(err)
	}
	remoteClient := SessionAuthorityClient(client)
	var outage *scopedLeaseReadOutage
	if withOutage {
		outage = &scopedLeaseReadOutage{SessionAuthorityClient: client, partition: protectedText(protectedBindingKey(tenant, account)["pk"]), entered: make(chan struct{})}
		remoteClient = outage
		revocationConfig.Registry.FreshnessLease = 800 * time.Millisecond
		revocationConfig.Registry.Timeout = 3 * time.Second
	}
	remoteRevocations, err := NewLocalProtectedRevocationOwner(table, remoteClient, actor, revocationConfig)
	if err != nil {
		t.Fatal(err)
	}
	verifier, signed := signedProtectedCredential(t)
	peerVerifier, peerSigned := signedProtectedCredential(t)
	cert, trust := ownedProtectedTLS(t)
	startHost := func(owner *sessionrevocation.Owner, idleRecheck *protectedruntime.IdleRecheckConfig) string {
		t.Helper()
		listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		hostCtx, stopHost := context.WithCancel(ctx)
		host, err := protectedruntime.Start(hostCtx, listener, protectedruntime.Config{
			Accounts: idleAccountFixtures{
				first: protectedAccountFixture{verifier, tenant, account}, second: protectedAccountFixture{peerVerifier, tenant, peerAccount},
			}, Sessions: authority, LocalRegistry: owner.Registry(), IdleRecheck: idleRecheck,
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
			stopHost()
			t.Fatal(err)
		}
		t.Cleanup(func() {
			stopHost()
			if err := host.Wait(); err != nil {
				t.Error(err)
			}
		})
		return host.Addr().String()
	}
	var remoteRecheck *protectedruntime.IdleRecheckConfig
	if !withStream {
		remoteRecheck = &protectedruntime.IdleRecheckConfig{Interval: 100 * time.Millisecond, Budget: time.Second, Batch: 1}
		if withOutage {
			remoteRecheck.Budget = 200 * time.Millisecond
		}
	}
	address, remoteAddress := startHost(revocations, nil), startHost(remoteRevocations, remoteRecheck)
	dialOwned := func(ctx context.Context, network, target string) (net.Conn, error) {
		if network != "tcp" || (target != address && target != remoteAddress) {
			return nil, errors.New("refused a non-owned connection")
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp4", target)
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
	open := func(address string) *websocket.Conn {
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
	socket, localPeer, remoteTarget, peer := open(address), open(address), open(remoteAddress), open(remoteAddress)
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
	}{{socket, token}, {localPeer, peerToken}, {peer, peerToken}, {remoteTarget, token}} {
		if command(c.socket, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: c.token}}).Connect == nil {
			t.Fatal("verified connection did not return a connect receipt")
		}
		if command(c.socket, &protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topic}}).Subscribe == nil {
			t.Fatal("verified connection did not subscribe before becoming idle")
		}
	}
	if local, remote := revocations.Registry().Stats(), remoteRevocations.Registry().Stats(); local.Occupancy != 2 || remote.Occupancy != 2 || local.Reserved != 0 || remote.Reserved != 0 {
		t.Fatal("the local and remote physical connections were not fully registered")
	}
	peerPrincipal, _ := sessionregistry.NewPrincipal(tenant, peerAccount.String())
	blocked, err := revocations.Revoke(ctx, peerPrincipal, peerActor.Generation-1)
	if !errors.Is(err, sessionrevocation.ErrUnconfirmed) || blocked.Evidence != sessionrevocation.NoEvidence || blocked.Generation != 0 {
		t.Fatal("tenant reading broadened writer scope or disclosed peer generation", err)
	}

	awaitTerminal := func(socket *websocket.Conn) {
		t.Helper()
		if err := socket.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
			t.Fatal(err)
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
			return
		}
	}
	awaitOccupancy := func(registry *sessionregistry.Registry, expected int) {
		t.Helper()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for registry.Stats().Occupancy != expected {
			select {
			case <-ctx.Done():
				t.Fatal("the physical close did not release registry capacity")
			case <-ticker.C:
			}
		}
	}
	var pendingRead chan struct{}
	var releaseRead context.CancelFunc
	if outage != nil {
		outage.offline.Store(true)
		pendingRead = make(chan struct{})
		holdCtx, release := context.WithTimeout(context.WithValue(ctx, leaseHoldReadKey{}, struct{}{}), 2500*time.Millisecond)
		releaseRead = release
		defer func() { release(); <-pendingRead }()
		principal, _ := sessionregistry.NewPrincipal(tenant, account.String())
		go func() {
			defer close(pendingRead)
			_, _ = remoteRevocations.Registry().Reconcile(holdCtx, principal)
		}()
		select {
		case <-outage.entered:
		case <-holdCtx.Done():
			t.Fatal("scoped authority read did not enter the test boundary")
		}
	} else {
		// Leave the subscribed socket idle: no new command can trigger revalidation.
		// 保持已订阅连接空闲：不发送任何会触发重新校验的新命令。
		principal, _ := sessionregistry.NewPrincipal(tenant, account.String())
		result, err := revocations.Revoke(ctx, principal, actor.Generation)
		if (err != nil && !errors.Is(err, sessionrevocation.ErrLocalPending)) ||
			result.Evidence != sessionrevocation.AdvancedByThisCall || result.Generation != actor.Generation+1 ||
			result.Details.Notified != 1 || result.Details.Failed != 0 {
			t.Fatal("durable revocation did not notify the registered local connection", err)
		}
		awaitTerminal(socket)
		awaitOccupancy(revocations.Registry(), 1)
		if withStream {
			if remoteRevocations.Registry().Stats().Occupancy != 2 {
				t.Fatal("the remote registry changed before processing the stream notice")
			}
			notice := awaitEmulatorGenerationNotice(t, ctx, table, principal)
			if notice.Generation != result.Generation {
				t.Fatal("stream did not report the committed generation")
			}
			// A claimed generation ahead of DynamoDB cannot close either remote connection.
			// 高于 DynamoDB 已提交值的代次不能关闭任一远端连接。
			early, err := remoteRevocations.Registry().ReconcileAtLeast(ctx, notice.Principal, notice.Generation+1)
			if !errors.Is(err, sessionregistry.ErrUnavailable) || early.Notified != 0 || remoteRevocations.Registry().Stats().Occupancy != 2 {
				t.Fatal("unconfirmed stream generation affected a remote socket")
			}
			reconciled, err := remoteRevocations.Registry().ReconcileAtLeast(ctx, notice.Principal, notice.Generation)
			if err != nil || reconciled.Notified != 1 || reconciled.Failed != 0 {
				t.Fatal("the remote registry did not confirm the signal against DynamoDB", err)
			}
		}
	}
	awaitTerminal(remoteTarget)
	awaitOccupancy(remoteRevocations.Registry(), 1)
	unaffectedConnections := []*websocket.Conn{localPeer, peer}
	if outage != nil {
		select {
		case <-pendingRead:
			t.Fatal("physical close did not finish while the fixture read was still pending")
		default:
		}
		releaseRead()
		<-pendingRead
		if outage.failures.Load() == 0 {
			t.Fatal("idle socket closure was not exercised during the scoped read outage")
		}
		outage.offline.Store(false)
		recovered := open(remoteAddress)
		if command(recovered, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: token}}).Connect == nil ||
			command(recovered, &protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topic}}).Subscribe == nil {
			t.Fatal("a newly admitted target did not recover after authority became available")
		}
		unaffectedConnections = append(unaffectedConnections, socket, recovered)
	}
	for _, unaffected := range unaffectedConnections {
		if unaffected.SetReadDeadline(time.Now().Add(3*time.Second)) != nil || unaffected.SetWriteDeadline(time.Now().Add(3*time.Second)) != nil {
			t.Fatal("could not bound the unaffected peer WebSocket")
		}
		if command(unaffected, &protocol.Command{Id: 3, Unsubscribe: &protocol.UnsubscribeRequest{Channel: topic}}).Unsubscribe == nil ||
			command(unaffected, &protocol.Command{Id: 4, Subscribe: &protocol.SubscribeRequest{Channel: topic}}).Subscribe == nil {
			t.Fatal("the unrelated account did not remain connected and authorized")
		}
		if err := unaffected.Close(); err != nil {
			t.Fatal("could not close the remaining peer WebSocket")
		}
	}
	awaitOccupancy(revocations.Registry(), 0)
	awaitOccupancy(remoteRevocations.Registry(), 0)
	if withOutage {
		t.Log("An idle target socket closed while a scoped DynamoDB read was still pending; the healthy node and peer remained connected, and fresh admission recovered")
	} else if withStream {
		t.Log("DynamoDB stream and confirmed generation closed both idle target sockets while preserving both same-tenant peer sockets")
	} else {
		t.Log("Periodic strong-read recheck closed the remote idle target socket with no stream or notification; both same-tenant peer sockets remained authorized")
	}
}
