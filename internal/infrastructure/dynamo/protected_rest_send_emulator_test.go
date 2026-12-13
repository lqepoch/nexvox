package dynamo

import (
	"context"
	"crypto/rand"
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
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/sessionrevocation"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/platform/protectedruntime"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

type ownedSendGrantRaceClient struct {
	SessionAuthorityClient
	intercept atomic.Bool
	uncertain atomic.Bool
	coherent  atomic.Uint32
	advance   func(context.Context) error
}

func (c *ownedSendGrantRaceClient) TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, opt ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	if c.intercept.Swap(false) {
		if err := c.advance(ctx); err != nil {
			return nil, err
		}
		if c.uncertain.Swap(false) {
			return nil, errors.New("owned fixture withheld the transaction response")
		}
	}
	return c.SessionAuthorityClient.TransactWriteItems(ctx, in, opt...)
}

func (c *ownedSendGrantRaceClient) TransactGetItems(ctx context.Context, in *dynamodb.TransactGetItemsInput, opt ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error) {
	c.coherent.Add(1)
	return c.SessionAuthorityClient.TransactGetItems(ctx, in, opt...)
}

func TestAWSEmulatorProtectedRESTSend(t *testing.T) {
	if os.Getenv(localfixture.AWSEmulatorDirEnv) == "" || os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires an owned AWS Emulator integration run")
	}
	cognito := ownedEmulatorAccessToken(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	authorityTable := localfixture.Table(t, ctx, client)
	directoryTable := localfixture.Table(t, ctx, client)
	messageTable := localfixture.Table(t, ctx, client)
	tenant, _ := channel.ParseTenantID("protected-tenant")
	world, _ := channel.ParseWorldID("protected-world")
	room, _ := channel.ParseChannelID("protected-room")
	route, _ := channel.NewWorldChannelKey(tenant, world, room)
	account, _ := identity.ParseUserID("protected-account")
	character, _ := message.ParseID("protected-character")
	issuer, _ := message.ParseID("protected-session-issuer")
	audience, _ := message.ParseID("protected-session-audience")
	actor := identity.ProtectedActor{Tenant: tenant, Account: account, Character: character, World: world, Generation: 1, Revision: 1}
	seedActor := func(who identity.ProtectedActor) {
		t.Helper()
		key := protectedBindingKey(who.Tenant, who.Account)
		row := protectedActorItem(who)
		row["pk"], row["sk"], row["schema"] = key["pk"], key["sk"], protectedS(bindingSchema)
		row["active"], row["valid_ns"] = &types.AttributeValueMemberBOOL{Value: true}, protectedInt(time.Now().Add(time.Minute).UnixNano())
		if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &authorityTable, Item: row}); err != nil {
			t.Fatal("could not seed the owned account binding")
		}
	}
	seedActor(actor)
	external := identity.IssuerSubject{Issuer: cognito.identity.Issuer, Subject: cognito.identity.Subject}
	directoryKey := cognitoBindingKey(external)
	directoryRow := map[string]types.AttributeValue{
		"pk": directoryKey["pk"], "sk": directoryKey["sk"], "schema": protectedS(cognitoBindingSchema),
		"issuer": protectedS(external.Issuer), "subject": protectedS(external.Subject), "tenant": protectedS(tenant.String()),
		"account": protectedS(account.String()), "active": &types.AttributeValueMemberBOOL{Value: true}, "valid_ns": protectedInt(time.Now().Add(time.Minute).UnixNano()),
	}
	if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &directoryTable, Item: directoryRow}); err != nil {
		t.Fatal("could not seed the owned identity directory")
	}
	directory, err := NewCognitoBindingResolver(CognitoBindingConfig{
		Issuer: external.Issuer, Tenant: tenant, Table: directoryTable, Timeout: time.Second,
	}, client)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := NewSessionAuthority(authorityTable, client)
	if err != nil {
		t.Fatal(err)
	}
	worldSubs, err := NewProtectedWorldSubscription(authorityTable, client)
	if err != nil {
		t.Fatal(err)
	}
	liveOwner, err := NewProtectedWorldGrantOwner(authorityTable, route, WorldGrantSubscribe, client)
	if err != nil {
		t.Fatal(err)
	}
	sendOwner, err := NewProtectedWorldGrantOwner(authorityTable, route, WorldGrantSend, client)
	if err != nil {
		t.Fatal(err)
	}
	setWorldGrant := func(revision uint64, allow bool) {
		t.Helper()
		if got, err := liveOwner.Set(ctx, revision-1, allow); err != nil || got != revision {
			t.Fatal("could not advance the owned public World subscription grant", err)
		}
	}
	setSendGrant := func(ctx context.Context, revision uint64, allow bool) error {
		_, err := sendOwner.Set(ctx, revision-1, allow)
		return err
	}
	var revokeRevision atomic.Uint64
	revokeRevision.Store(2)
	guarded := &ownedSendGrantRaceClient{SessionAuthorityClient: client, advance: func(run context.Context) error {
		return setSendGrant(run, revokeRevision.Load(), false)
	}}
	repo, err := NewRepository(guarded, messageTable)
	if err != nil {
		t.Fatal(err)
	}
	appender, err := NewRouteFencedProtectedWorldAppender(repo, authorityTable)
	if err != nil {
		t.Fatal(err)
	}
	revocationOwner, err := NewLocalProtectedRevocationOwner(authorityTable, client, actor, sessionrevocation.Config{
		AuthorityTimeout: time.Second, ReconcileTimeout: time.Second,
		Registry: sessionregistry.Config{GlobalLimit: 4, PerUserLimit: 2, ConcurrentNotify: 1, Timeout: time.Second,
			RetryDelay: time.Second, FreshnessLease: 3 * time.Second, Now: time.Now},
	})
	if err != nil {
		t.Fatal(err)
	}
	var allowed atomic.Bool
	allowed.Store(true)
	cert, trust := ownedProtectedTLS(t)
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hostCtx, stopHost := context.WithCancel(ctx)
	defer stopHost()
	var holdRead atomic.Bool
	entered, left := make(chan struct{}, 1), make(chan struct{}, 1)
	readAudience := func(readCtx context.Context, requested channel.WorldChannelKey) (worldruntime.AudienceObservation, error) {
		if !holdRead.Load() {
			return worldSubs.Observe(readCtx, requested)
		}
		select {
		case entered <- struct{}{}:
		default:
		}
		<-readCtx.Done()
		select {
		case left <- struct{}{}:
		default:
		}
		return worldruntime.AudienceObservation{}, readCtx.Err()
	}
	host, err := protectedruntime.Start(hostCtx, listener, protectedruntime.Config{
		Accounts: durableProtectedAccountFixture{cognito.verifier, directory}, Sessions: authority,
		Session: identity.SessionConfig{Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: 30 * time.Second, Timeout: time.Second},
		// Subscription permission alone must never authorize a send.
		// 仅凭订阅权限绝不能获得发送资格。
		Authorize:   worldSubs.Authorize,
		Certificate: cert, Exchange: 2 * time.Second, ReadHeader: time.Second, ReadRequest: 2 * time.Second,
		Write: 4 * time.Second, Idle: 3 * time.Second, Drain: 2 * time.Second,
		LocalRevocations: revocationOwner,
		IdleRecheck:      &protectedruntime.IdleRecheckConfig{Interval: 100 * time.Millisecond, Budget: 200 * time.Millisecond, Batch: 4},
		WorldAudience: &protectedruntime.WorldAudienceConfig{Route: route, Read: readAudience,
			Timing: worldruntime.AudienceConfig{Refresh: 100 * time.Millisecond, Timeout: 200 * time.Millisecond, Lease: 650 * time.Millisecond}},
		WorldSend: &protectedruntime.WorldSendConfig{
			Authorize: func(_ context.Context, subject identity.ProtectedActor, requested channel.WorldChannelKey) error {
				if !allowed.Load() || subject != actor || requested != route {
					return send.ErrDenied
				}
				return nil
			},
			Append: appender, Timeout: 3 * time.Second,
			Settings: send.Config{Now: time.Now, Timeout: 2 * time.Second, NewID: func(context.Context) (message.ID, error) {
				return message.ParseID("m-" + rand.Text())
			}},
		},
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
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: trust, MinVersion: tls.VersionTLS13},
		DialContext: func(ctx context.Context, network, target string) (net.Conn, error) {
			if network != "tcp" || target != address {
				return nil, errors.New("refused a non-owned integration endpoint")
			}
			return (&net.Dialer{}).DialContext(ctx, "tcp4", address)
		},
	}
	t.Cleanup(transport.CloseIdleConnections)
	web := &http.Client{Transport: transport, Timeout: 4 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	post := func(path, bearer, key, body string, expected int) []byte {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+address+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+bearer)
		request.Header.Set("Content-Type", "application/json")
		if key != "" {
			request.Header.Set("Idempotency-Key", key)
		}
		resp, err := web.Do(request)
		if err != nil {
			t.Fatal("owned HTTPS request failed", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != expected || resp.Header.Get("Cache-Control") != "private, no-store" {
			t.Fatalf("unexpected protected HTTPS status: got %d want %d", resp.StatusCode, expected)
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if err != nil {
			t.Fatal("could not read protected HTTPS response")
		}
		return data
	}
	var issued struct {
		Token string `json:"sessionToken"`
	}
	if err := json.Unmarshal(post(httpapi.ProtectedExchangePath, cognito.token, "", `{"characterId":"protected-character"}`, http.StatusCreated), &issued); err != nil || issued.Token == "" {
		t.Fatal("the Cognito-to-protected-session exchange did not issue a bearer")
	}
	topic, err := worldruntime.AudienceTopic(route, 1)
	if err != nil {
		t.Fatal(err)
	}
	dialer := websocket.Dialer{TLSClientConfig: transport.TLSClientConfig.Clone(), NetDialContext: transport.DialContext,
		HandshakeTimeout: time.Second, Subprotocols: []string{"centrifuge-json"}}
	socket, _, err := dialer.DialContext(ctx, "wss://"+address+"/connection/websocket", nil)
	if err != nil {
		t.Fatal("could not open the owned protected WSS", err)
	}
	t.Cleanup(func() { _ = socket.Close() })
	if socket.SetReadDeadline(time.Now().Add(5*time.Second)) != nil || socket.SetWriteDeadline(time.Now().Add(5*time.Second)) != nil {
		t.Fatal("could not bound the owned protected WSS")
	}
	var id uint32
	command := func(cmd *protocol.Command) *protocol.Reply {
		t.Helper()
		id++
		cmd.Id = id
		frame, err := protocol.NewJSONCommandEncoder().Encode(cmd)
		if err != nil || socket.WriteMessage(websocket.TextMessage, frame) != nil {
			t.Fatal("could not submit a native JSON command", err)
		}
		kind, frame, err := socket.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			t.Fatal("could not read a native JSON reply", err)
		}
		out, err := protocol.NewJSONReplyDecoder(frame).Decode()
		if err != nil || out == nil || out.Id != cmd.Id {
			t.Fatal("could not match the native JSON reply to its command", err)
		}
		return out
	}
	if connected := command(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: issued.Token}}); connected.Error != nil || connected.Connect == nil {
		t.Fatal("Cognito-backed protected WSS did not admit the active session")
	}
	subscribe := func(name string, allow bool) {
		t.Helper()
		wait := time.NewTicker(20 * time.Millisecond)
		defer wait.Stop()
		until := time.NewTimer(2 * time.Second)
		defer until.Stop()
		for {
			got := command(&protocol.Command{Subscribe: &protocol.SubscribeRequest{Channel: name}})
			if allow == (got.Error == nil && got.Subscribe != nil) && (allow || got.Error != nil) {
				return
			}
			if !allow {
				t.Fatal("unauthorized revision unexpectedly subscribed")
			}
			select {
			case <-wait.C:
			case <-until.C:
				t.Fatal("protected runtime did not observe the expected revision")
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	subscribe(topic, false)
	setWorldGrant(1, true)
	subscribe(topic, true)
	if unsubscribed := command(&protocol.Command{Id: 4, Unsubscribe: &protocol.UnsubscribeRequest{Channel: topic}}); unsubscribed.Error != nil {
		t.Fatal("could not leave the protected channel")
	}
	setWorldGrant(2, false)
	subscribe(topic, false)
	if _, err := liveOwner.Set(ctx, 1, true); !errors.Is(err, ErrConflict) {
		t.Fatal("a stale subscription revision was allowed to overwrite the disabled grant", err)
	}
	subscribe(topic, false)
	type grantUpdate struct {
		revision uint64
		err      error
	}
	updates := make(chan grantUpdate, 2)
	for _, enable := range []bool{true, false} {
		go func() {
			revision, err := liveOwner.Set(ctx, 2, enable)
			updates <- grantUpdate{revision, err}
		}()
	}
	var advanced, conflicted int
	for range 2 {
		update := <-updates
		switch {
		case update.revision == 3 && update.err == nil:
			advanced++
		case errors.Is(update.err, ErrConflict):
			conflicted++
		default:
			t.Fatal("unexpected concurrent grant result", update.err)
		}
	}
	if advanced != 1 || conflicted != 1 {
		t.Fatal("concurrent grant owners did not enforce one winning revision")
	}
	setWorldGrant(4, true)
	currentTopic, err := worldruntime.AudienceTopic(route, 4)
	if err != nil {
		t.Fatal(err)
	}
	subscribe(currentTopic, true)
	subscribe(topic, false)
	legacy, err := adapter.WorldTopic(route)
	if err != nil {
		t.Fatal(err)
	}
	subscribe(legacy, false)
	if out := command(&protocol.Command{Publish: &protocol.PublishRequest{Channel: currentTopic, Data: []byte(`"must-not-publish"`)}}); out.Error == nil {
		t.Fatal("the granted audience opened the client publish path")
	}
	otherRoom, _ := channel.ParseChannelID("not-allowed")
	otherRoute, _ := channel.NewWorldChannelKey(tenant, world, otherRoom)
	malformed := protectedWorldSubscriptionKey(otherRoute)
	malformed["schema"] = protectedS(protectedWorldSubscriptionSchema)
	malformed["tenant"], malformed["world"], malformed["channel"] = protectedS(tenant.String()), protectedS(world.String()), protectedS(otherRoom.String())
	malformed["revision"], malformed["public_live"] = protectedUint(0), &types.AttributeValueMemberBOOL{Value: true}
	if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &authorityTable, Item: malformed}); err != nil {
		t.Fatal("could not seed the deliberately malformed sibling grant", err)
	}
	otherTopic, err := worldruntime.AudienceTopic(otherRoute, 4)
	if err != nil {
		t.Fatal(err)
	}
	if out := command(&protocol.Command{Id: 8, Subscribe: &protocol.SubscribeRequest{Channel: otherTopic}}); out.Error == nil {
		t.Fatal("a grant for one World channel admitted a sibling channel")
	}
	prefix := "/v1/tenants/protected-tenant/worlds/protected-world/channels/"
	path := prefix + "protected-room/messages"
	const payload = `{"body":"first signed World message"}`
	const key = "rest-protected-key"
	post(path, cognito.token, key, payload, http.StatusUnauthorized)
	post(prefix+"not-allowed/messages", issued.Token, key, payload, http.StatusForbidden)
	post(path, issued.Token, key, payload, http.StatusForbidden)
	if err := setSendGrant(ctx, 1, true); err != nil {
		t.Fatal("could not provision initial send grant", err)
	}
	if _, err := sendOwner.Set(ctx, 0, false); !errors.Is(err, ErrConflict) {
		t.Fatal("a second create overwrote the existing independent send grant", err)
	}
	accepted := post(path, issued.Token, key, payload, http.StatusAccepted)
	var receipt struct {
		ID         string   `json:"messageId"`
		Milestones []string `json:"milestones"`
	}
	if err := json.Unmarshal(accepted, &receipt); err != nil || receipt.ID == "" || len(receipt.Milestones) != 1 || receipt.Milestones[0] != "DELIVERY_MILESTONE_ACCEPTED" ||
		string(post(path, issued.Token, key, payload, http.StatusAccepted)) != string(accepted) {
		t.Fatal("protected REST did not return only the exact stable accepted receipt")
	}
	allowed.Store(false)
	denied := post(path, issued.Token, key, payload, http.StatusForbidden)
	if strings.Contains(string(denied), receipt.ID) {
		t.Fatal("revoked send policy disclosed the old receipt")
	}
	allowed.Store(true)
	guarded.intercept.Store(true)
	raced := post(path, issued.Token, key, payload, http.StatusForbidden)
	if guarded.intercept.Load() || strings.Contains(string(raced), receipt.ID) {
		t.Fatal("grant change after admission did not fence receipt exposure")
	}
	post(path, issued.Token, "disabled-new-key", payload, http.StatusForbidden)
	if err := setSendGrant(ctx, 3, true); err != nil {
		t.Fatal("could not reopen the owned route with a new revision", err)
	}
	changed := post(path, issued.Token, key, payload, http.StatusForbidden)
	if strings.Contains(string(changed), receipt.ID) {
		t.Fatal("a new grant revision exposed the earlier revision's receipt")
	}
	newAccepted := post(path, issued.Token, "new-grant-key", payload, http.StatusAccepted)
	var newReceipt struct {
		ID string `json:"messageId"`
	}
	if err := json.Unmarshal(newAccepted, &newReceipt); err != nil || newReceipt.ID == "" || newReceipt.ID == receipt.ID {
		t.Fatal("new route grant did not create an independent accepted receipt")
	}
	reads := guarded.coherent.Load()
	revokeRevision.Store(4)
	guarded.uncertain.Store(true)
	guarded.intercept.Store(true)
	uncertain := post(path, issued.Token, "new-grant-key", payload, http.StatusForbidden)
	if guarded.coherent.Load() != reads+1 || guarded.uncertain.Load() || strings.Contains(string(uncertain), newReceipt.ID) {
		t.Fatal("ambiguous response reused a receipt without a coherent current route grant")
	}
	next := actor
	next.Generation++
	next.Revision++
	seedActor(next)
	stale := post(path, issued.Token, key, payload, http.StatusUnauthorized)
	if strings.Contains(string(stale), receipt.ID) {
		t.Fatal("revoked application session disclosed the old receipt")
	}
	// This probe owns the audience reader separately from the peer's WebSocket close handshake.
	// 此探针单独验证观众读取器，不依赖对端完成 WebSocket 关闭握手。
	if err := socket.Close(); err != nil {
		t.Fatal("could not release the owned WebSocket before the reader drain", err)
	}
	holdRead.Store(true)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("owned audience reader did not enter the cancellation probe")
	}
	stopHost()
	if err := host.Wait(); err != nil {
		t.Fatal("owned host did not drain the audience reader", err)
	}
	select {
	case <-left:
	default:
		t.Fatal("host Wait returned before the owned reader exited")
	}
	t.Log("Cognito PKCE identity exchanged to an opaque session, with revisioned WSS and independent fenced REST")
}
