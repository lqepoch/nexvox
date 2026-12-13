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

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	stream "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/publication"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/sessionrevocation"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
	"github.com/lqepoch/nexvox/internal/platform/protectedruntime"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

type ownedStreamPollWitness struct {
	protectedWorldStreamClient
	nextPage chan struct{}
	calls    int
}

func (w *ownedStreamPollWitness) GetRecords(ctx context.Context, in *dynamodbstreams.GetRecordsInput, opts ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetRecordsOutput, error) {
	w.calls++
	if w.calls == 2 {
		close(w.nextPage)
	}
	return w.protectedWorldStreamClient.GetRecords(ctx, in, opts...)
}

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
	exerciseOwnedProtectedRESTSend(t, false)
}

func TestAWSEmulatorProtectedRESTSendHostStream(t *testing.T) {
	if os.Getenv("NEXVOX_DYNAMO_VALKEY_SERVER") == "" {
		t.Skip("requires the owned TLS Valkey integration runtime")
	}
	exerciseOwnedProtectedRESTSend(t, true)
}

func exerciseOwnedProtectedRESTSend(t *testing.T, hostOwnsStream bool) {
	t.Helper()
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
	messageTable := localfixture.TableWithGenerationStream(t, ctx, client)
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
	registryConfig := sessionregistry.Config{GlobalLimit: 4, PerUserLimit: 2, ConcurrentNotify: 1, Timeout: time.Second,
		RetryDelay: time.Second, FreshnessLease: 3 * time.Second, Now: time.Now}
	var registry *sessionregistry.Registry
	if hostOwnsStream {
		registry, err = authority.NewReadOnlyLocalRegistry(tenant, registryConfig)
	} else {
		var mutationOwner *sessionrevocation.Owner
		mutationOwner, err = NewLocalProtectedRevocationOwner(authorityTable, client, actor, sessionrevocation.Config{
			AuthorityTimeout: time.Second, ReconcileTimeout: time.Second, Registry: registryConfig,
		})
		if err == nil {
			registry = mutationOwner.Registry()
		}
	}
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
	var broker *valkey.ProtectedLoopback
	var dispatch worldruntime.ProtectedDispatch
	if bin := os.Getenv("NEXVOX_DYNAMO_VALKEY_SERVER"); bin != "" {
		broker = ownedProtectedClaimBroker(t, ctx, bin)
		dispatch = appender
	}
	var prepareStream protectedruntime.WorldStreamPrepare
	var streamBinding *ProtectedWorldShard
	streamStopped := make(chan struct{})
	if hostOwnsStream {
		streamClient, arn, shard, closeStream := openOwnedTableStream(t, ctx, messageTable)
		t.Cleanup(closeStream)
		prepareStream = func(prepare context.Context, exact channel.WorldChannelKey, dispatch func(context.Context, channel.WorldChannelKey, message.ID, string) error) (func(context.Context) error, error) {
			w, err := appender.OpenProtectedWorldShard(prepare, streamClient, arn, shard, exact, "formal-host-stream", "", dispatch)
			if err != nil {
				return nil, err
			}
			if _, err := w.RestoreCheckpoint(prepare); err != nil {
				return nil, err
			}
			streamBinding = w
			return func(owner context.Context) error {
				defer close(streamStopped)
				_, err := w.Run(owner, 150*time.Millisecond)
				return err
			}, nil
		}
	}
	var accountAuth identity.CognitoAccount = durableProtectedAccountFixture{cognito.verifier, directory}
	if hostOwnsStream {
		ownedAuth, err := identity.StartCognitoLocal(hostCtx, identity.Config{
			Cognito: cognitoConfigForLocalHost(cognito, external.Issuer), Tenant: tenant, Resolver: directory,
			RefreshInterval: 30 * time.Second, RefreshTimeout: time.Second, BindingTimeout: time.Second, MaxBindingAge: 30 * time.Second,
		}, cognito.emulator)
		if err != nil {
			t.Fatal("the local host could not start the shared Cognito authenticator", err)
		}
		t.Cleanup(func() {
			drain, stop := context.WithTimeout(context.Background(), time.Second)
			defer stop()
			if err := ownedAuth.Close(drain); err != nil {
				t.Error(err)
			}
		})
		accountAuth = ownedAuth
	}
	host, err := protectedruntime.Start(hostCtx, listener, protectedruntime.Config{
		Accounts: accountAuth, Sessions: authority,
		Session: identity.SessionConfig{Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: 30 * time.Second, Timeout: time.Second},
		// Subscription permission alone must never authorize a send.
		// 仅凭订阅权限绝不能获得发送资格。
		Authorize:   worldSubs.Authorize,
		Certificate: cert, Exchange: 2 * time.Second, ReadHeader: time.Second, ReadRequest: 2 * time.Second,
		Write: 4 * time.Second, Idle: 3 * time.Second, Drain: 2 * time.Second,
		LocalRegistry: registry,
		IdleRecheck:   &protectedruntime.IdleRecheckConfig{Interval: 100 * time.Millisecond, Budget: 200 * time.Millisecond, Batch: 4},
		WorldAudience: &protectedruntime.WorldAudienceConfig{Route: route, Read: readAudience, Broker: broker, Dispatch: dispatch, Stream: prepareStream,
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
		Token  string    `json:"sessionToken"`
		Expiry time.Time `json:"expiresAt"`
	}
	exchanged := time.Now()
	if err := json.Unmarshal(post(httpapi.ProtectedExchangePath, cognito.token, "", `{"characterId":"protected-character"}`, http.StatusCreated), &issued); err != nil || issued.Token == "" {
		t.Fatal("the Cognito-to-protected-session exchange did not issue a bearer")
	}
	if hostOwnsStream && (issued.Expiry.Before(exchanged.Add(20*time.Second)) || issued.Expiry.After(time.Now().Add(30*time.Second))) {
		t.Fatal("the formal stream host did not issue its bounded session lifetime")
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
	firstID, err := message.ParseID(receipt.ID)
	if err != nil {
		t.Fatal(err)
	}
	if hostOwnsStream {
		if streamBinding == nil {
			t.Fatal("formal host returned before preparing its stream")
		}
		kind, wire, err := socket.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			t.Fatal("the host-owned loop did not deliver to the live local socket", err)
		}
		frame, err := protocol.NewJSONReplyDecoder(wire).Decode()
		if err != nil || frame == nil || frame.Push == nil || frame.Push.Channel != currentTopic || frame.Push.Pub == nil {
			t.Fatal("the owned stream did not deliver on the exact protected route", err)
		}
		var delivered struct {
			ID         string    `json:"message_id"`
			Body       string    `json:"body"`
			AcceptedAt time.Time `json:"accepted_at"`
		}
		if err := json.Unmarshal(frame.Push.Pub.Data, &delivered); err != nil || delivered.ID != firstID.String() ||
			delivered.Body != "first signed World message" || delivered.AcceptedAt.IsZero() {
			t.Fatal("the host-owned loop did not deliver the exact committed frame", err)
		}
		probe, stopProbe := context.WithTimeout(ctx, 2*time.Second)
		defer stopProbe()
		tick := time.NewTicker(30 * time.Millisecond)
		defer tick.Stop()
		for {
			row, err := client.GetItem(probe, &dynamodb.GetItemInput{
				TableName: &authorityTable, Key: streamBinding.cursorKey(), ConsistentRead: aws.Bool(true),
			})
			if err == nil && validProtectedSequence(getString(row.Item, "sequence")) {
				break
			}
			select {
			case <-probe.Done():
				t.Fatal("the host-owned stream did not persist its checkpoint")
			case <-tick.C:
			}
		}
		if err := socket.SetReadDeadline(time.Now().Add(1500 * time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		stopHost()
		for {
			_, _, err := socket.ReadMessage()
			if err == nil {
				continue
			}
			var closed *websocket.CloseError
			if !errors.As(err, &closed) || closed.Code != int(upstream.DisconnectShutdown.Code) {
				t.Fatal("native client did not complete the owned server shutdown handshake", err)
			}
			break
		}
		if err := host.Wait(); err != nil {
			t.Fatal("the formal host did not drain its stream", err)
		}
		select {
		case <-streamStopped:
		default:
			t.Fatal("the formal host returned while its configured stream reader was running")
		}
		t.Log("Formal host automatically dispatched Cognito-authorized input through Streams and TLS Valkey, then drained")
		return
	}
	firstIntent, err := appender.Pending(ctx, route, firstID)
	if err != nil || firstIntent.Route != route || firstIntent.Envelope.ID() != firstID ||
		firstIntent.Envelope.Body() != "first signed World message" || firstIntent.Sender != actor || firstIntent.Revision != 1 {
		t.Fatal("the protected pending snapshot did not match the actual accepted write", err)
	}
	if _, err := appender.Pending(ctx, otherRoute, firstID); err == nil {
		t.Fatal("a sibling route recovered a protected pending body")
	}
	if err := host.DispatchProtected(ctx, otherRoute, firstID, "owned-foreign-dispatch"); err == nil {
		t.Fatal("the trusted host accepted an unconfigured route")
	}
	if broker == nil {
		if err := host.DispatchProtected(ctx, route, firstID, "owned-disabled-dispatch"); err == nil {
			t.Fatal("the host published without an explicitly attached protected broker")
		}
	} else {
		streamClient, streamARN, shardID, closeStream := openOwnedTableStream(t, ctx, messageTable)
		defer closeStream()
		raw := post(path, issued.Token, "formal-owned-dispatch-key", payload, http.StatusAccepted)
		var dispatchReceipt struct {
			ID string `json:"messageId"`
		}
		if err := json.Unmarshal(raw, &dispatchReceipt); err != nil || dispatchReceipt.ID == "" {
			t.Fatal("could not prepare an owned host dispatch receipt")
		}
		formalID, err := message.ParseID(dispatchReceipt.ID)
		if err != nil {
			t.Fatal(err)
		}
		intent, err := appender.Pending(ctx, route, formalID)
		if err != nil {
			t.Fatal(err)
		}
		expected, err := publication.Encode(intent.Envelope)
		if err != nil {
			t.Fatal(err)
		}
		var wake ProtectedWorldWake
		var formalRecord stream.Record
		awaitOwnedStreamRecord(t, ctx, messageTable, func(record stream.Record) bool {
			next, ok, err := DecodeProtectedWorldWake(record)
			if err != nil {
				t.Fatal(err)
			}
			if !ok || next.MessageID != formalID {
				return false
			}
			wake, formalRecord = next, record
			return true
		})
		if wake.Route != route {
			t.Fatal("stream wake did not preserve the exact route")
		}
		ordinaryID, _ := message.ParseID("ordinary-wake-control")
		ordinary, err := message.NewEnvelope(ordinaryID, "ordinary wake control", time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := repo.Append(ctx, route, "owned-ordinary", "ordinary-wake-key", ordinary); err != nil {
			t.Fatal("could not seed the ordinary outbox control", err)
		}
		ordinaryPK, _ := repo.layout.address(route.Tenant(), ordinaryID)
		awaitOwnedStreamRecord(t, ctx, messageTable, func(record stream.Record) bool {
			if record.EventName != stream.OperationTypeInsert || record.Dynamodb == nil {
				return false
			}
			key, ok := record.Dynamodb.Keys["pk"].(*stream.AttributeValueMemberS)
			if !ok || key == nil || key.Value != ordinaryPK {
				return false
			}
			if _, ok, err := DecodeProtectedWorldWake(record); ok || err != nil {
				t.Fatal("an ordinary outbox insert generated a protected wake", err)
			}
			return true
		})
		if confirmed, err := appender.ConfirmedWorldWake(ctx, wake); err != nil || confirmed {
			t.Fatal("pending protected wake was treated as confirmed", err)
		}
		reader := &ownedStreamPollWitness{protectedWorldStreamClient: streamClient, nextPage: make(chan struct{})}
		shard, err := appender.OpenProtectedWorldShard(ctx, reader, streamARN, shardID, route, "owned-formal-host", "", host.DispatchProtected)
		if err != nil {
			t.Fatal("the owned stream and shard did not match the formal host", err)
		}
		if position, err := shard.RestoreCheckpoint(ctx); err != nil || position != "" {
			t.Fatal("the fresh owned stream did not begin with an empty durable checkpoint", err)
		}
		type pollExit struct {
			checkpoint string
			err        error
		}
		pollContext, stopPoll := context.WithCancel(ctx)
		defer stopPoll()
		pollDone := make(chan pollExit, 1)
		go func() {
			checkpoint, err := shard.Run(pollContext, 150*time.Millisecond)
			pollDone <- pollExit{checkpoint, err}
		}()
		select {
		case <-reader.nextPage:
			stopPoll()
		case stopped := <-pollDone:
			t.Fatal("the owned poll loop quit before a second provider request", stopped.err)
		case <-ctx.Done():
			t.Fatal("the owned poll loop did not reach a second provider request", ctx.Err())
		}
		var stopped pollExit
		select {
		case stopped = <-pollDone:
		case <-time.After(time.Second):
			t.Fatal("the owned poll loop did not drain after cancellation")
		}
		checkpoint := stopped.checkpoint
		expectedSeq := aws.ToString(formalRecord.Dynamodb.SequenceNumber)
		if !errors.Is(stopped.err, context.Canceled) || checkpoint == "" || checkpoint != expectedSeq && !protectedSequenceAfter(checkpoint, expectedSeq) {
			t.Fatal("the formal shard did not dispatch its exact protected envelope before draining", stopped.err)
		}
		reopened, err := appender.OpenProtectedWorldShard(ctx, streamClient, streamARN, shardID, route, "owned-reopened-host", "",
			func(context.Context, channel.WorldChannelKey, message.ID, string) error {
				t.Fatal("the restarted reader redispatched a checkpointed record")
				return ErrUnknown
			})
		if err != nil {
			t.Fatal(err)
		}
		if checkpoint == "1" {
			t.Fatal("the provider did not advance beyond the stale checkpoint control")
		}
		if err := reopened.advanceCheckpoint(ctx, "1", "2"); !errors.Is(err, ErrUnknown) {
			t.Fatal("a stale owner overwrote the live durable checkpoint", err)
		}
		if position, err := reopened.RestoreCheckpoint(ctx); err != nil || position != checkpoint {
			t.Fatal("the fresh reader did not observe the durable authoritative cursor", err)
		}
		if after, err := reopened.Poll(ctx); err != nil || after == "" || after != checkpoint && !protectedSequenceAfter(after, checkpoint) {
			t.Fatal("the restarted reader did not retain its checkpoint", err)
		}
		firstBody, err := publication.Encode(firstIntent.Envelope)
		if err != nil {
			t.Fatal(err)
		}
		firstKind, firstFrame, err := socket.ReadMessage()
		if err != nil || firstKind != websocket.TextMessage {
			t.Fatal("the fresh durable reader did not deliver the older pending receipt", err)
		}
		firstReply, err := protocol.NewJSONReplyDecoder(firstFrame).Decode()
		if err != nil || firstReply == nil || firstReply.Push == nil || firstReply.Push.Channel != currentTopic ||
			firstReply.Push.Pub == nil || string(firstReply.Push.Pub.Data) != string(firstBody) {
			t.Fatal("the fresh durable reader did not preserve shard order on the actual socket", err)
		}
		kind, body, err := socket.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			t.Fatal("formal WSS did not observe the host's actual dispatch", err)
		}
		got, err := protocol.NewJSONReplyDecoder(body).Decode()
		if err != nil || got == nil || got.Push == nil || got.Push.Channel != currentTopic || got.Push.Pub == nil || string(got.Push.Pub.Data) != string(expected) {
			t.Fatal("the formal WSS did not observe the exact host frame", err)
		}
		if err := host.DispatchProtected(ctx, route, formalID, "owned-retry"); !errors.Is(err, ErrNotClaimable) {
			t.Fatal("the formal host retried an already dispatched intent", err)
		}
		if last, err := appender.ProcessProtectedWorldPage(ctx, route, "owned-replay", "", []stream.Record{formalRecord}, host.DispatchProtected); err != nil || last == "" || last != aws.ToString(formalRecord.Dynamodb.SequenceNumber) {
			t.Fatal("replayed confirmed insert was not checkpointable without another broker attempt", err)
		}
		if confirmed, err := appender.ConfirmedWorldWake(ctx, wake); err != nil || !confirmed {
			t.Fatal("the owned replay observer did not see durable confirmation", err)
		}
		changed := wake
		changed.revision++
		if confirmed, err := appender.ConfirmedWorldWake(ctx, changed); err != nil || confirmed {
			t.Fatal("a different acceptance revision inherited durable confirmation", err)
		}
		_, physical := protectedWorldAddresses(route.Tenant(), formalID)
		awaitOwnedStreamRecord(t, ctx, messageTable, func(record stream.Record) bool {
			if record.EventName != stream.OperationTypeModify || record.Dynamodb == nil {
				return false
			}
			key, ok := record.Dynamodb.Keys["pk"].(*stream.AttributeValueMemberS)
			if !ok || key == nil || key.Value != physical {
				return false
			}
			if _, ok, err := DecodeProtectedWorldWake(record); ok || err != nil {
				t.Fatal("a claim or settlement modification generated a second wake", err)
			}
			return true
		})
		raw = post(path, issued.Token, "formal-owned-recovery-key", payload, http.StatusAccepted)
		if err := json.Unmarshal(raw, &dispatchReceipt); err != nil || dispatchReceipt.ID == "" {
			t.Fatal("could not prepare an owned host recovery receipt")
		}
		recoverID, err := message.ParseID(dispatchReceipt.ID)
		if err != nil {
			t.Fatal(err)
		}
		intent, err = appender.Pending(ctx, route, recoverID)
		if err != nil {
			t.Fatal(err)
		}
		expected, err = publication.Encode(intent.Envelope)
		if err != nil {
			t.Fatal(err)
		}
		short, abandon := context.WithTimeout(ctx, 400*time.Millisecond)
		if _, err := appender.ClaimOnce(short, route, recoverID, "owned-formal-abandoned"); err != nil {
			abandon()
			t.Fatal(err)
		}
		<-short.Done()
		abandon()
		if err := host.RecoverProtected(ctx, route, recoverID, "owned-formal-recovered"); err != nil {
			t.Fatal("the formal host did not recover the never-started exact reservation", err)
		}
		kind, body, err = socket.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			t.Fatal("formal WSS did not observe the recovered dispatch", err)
		}
		got, err = protocol.NewJSONReplyDecoder(body).Decode()
		if err != nil || got == nil || got.Push == nil || got.Push.Channel != currentTopic || got.Push.Pub == nil || string(got.Push.Pub.Data) != string(expected) {
			t.Fatal("formal WSS did not observe the exact recovered frame", err)
		}
		t.Log("A guarded DynamoDB Streams insert woke the exact formal host dispatch through TLS Valkey")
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
	if item, err := appender.Pending(ctx, route, firstID); err == nil || item.Envelope.ID().String() != "" {
		t.Fatal("a revoked grant exposed an accepted pending body")
	}
	post(path, issued.Token, "disabled-new-key", payload, http.StatusForbidden)
	if err := setSendGrant(ctx, 3, true); err != nil {
		t.Fatal("could not reopen the owned route with a new revision", err)
	}
	changed := post(path, issued.Token, key, payload, http.StatusForbidden)
	if strings.Contains(string(changed), receipt.ID) {
		t.Fatal("a new grant revision exposed the earlier revision's receipt")
	}
	if item, err := appender.Pending(ctx, route, firstID); err == nil || item.Envelope.ID().String() != "" {
		t.Fatal("a reopened grant recovered a retired pending intent")
	}
	newAccepted := post(path, issued.Token, "new-grant-key", payload, http.StatusAccepted)
	var newReceipt struct {
		ID string `json:"messageId"`
	}
	if err := json.Unmarshal(newAccepted, &newReceipt); err != nil || newReceipt.ID == "" || newReceipt.ID == receipt.ID {
		t.Fatal("new route grant did not create an independent accepted receipt")
	}
	newID, err := message.ParseID(newReceipt.ID)
	if err != nil {
		t.Fatal(err)
	}
	if item, err := appender.Pending(ctx, route, newID); err != nil || item.Envelope.ID() != newID || item.Revision != 3 {
		t.Fatal("the new authorized grant could not independently read its exact accepted intent", err)
	}
	if !hostOwnsStream {
		makeIntent := func(key string) message.ID {
			t.Helper()
			var receipt struct {
				ID string `json:"messageId"`
			}
			if err := json.Unmarshal(post(path, issued.Token, key, payload, http.StatusAccepted), &receipt); err != nil {
				t.Fatal(err)
			}
			id, err := message.ParseID(receipt.ID)
			if err != nil {
				t.Fatal(err)
			}
			return id
		}
		verifyProtectedShardPublishHandoff(t, ctx, client, authorityTable, messageTable, appender, route, makeIntent("shard-old-claim"), makeIntent("shard-new-claim"))
	}
	type outcome struct {
		c   *ProtectedWorldClaim
		err error
	}
	claimed := make(chan outcome, 2)
	for _, writer := range []string{"owned-first-worker", "owned-second-worker"} {
		go func() { c, err := appender.ClaimOnce(ctx, route, newID, writer); claimed <- outcome{c, err} }()
	}
	var winner *ProtectedWorldClaim
	for range 2 {
		got := <-claimed
		if got.err != nil {
			if !errors.Is(got.err, ErrNotClaimable) || got.c != nil {
				t.Fatal("unexpected competing claim outcome", got.err)
			}
			continue
		}
		if got.c == nil || winner != nil {
			t.Fatal("the same protected intent was claimed twice")
		}
		winner = got.c
	}
	if winner == nil {
		t.Fatal("no contender acquired the protected intent")
	}
	copyOfWinner := *winner
	var producer *upstream.Node
	if broker != nil {
		producer, err = upstream.New(upstream.Config{})
		if err != nil {
			t.Fatal(err)
		}
		release, err := broker.Attach(producer)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			stopped, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := producer.Shutdown(stopped); err != nil {
				t.Error(err)
			}
			release()
		})
		if err := producer.Run(); err != nil {
			t.Fatal(err)
		}
	}
	checkStatus := func(id message.ID, want string) {
		t.Helper()
		_, pk := protectedWorldAddresses(route.Tenant(), id)
		read, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &messageTable, ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{"pk": str(pk), "sk": str(outboxSK)}})
		if err != nil || read == nil || getString(read.Item, "state") != want {
			t.Fatal("protected claim state did not match the broker evidence", err)
		}
	}
	publish := func(expected message.ID, body *[]byte) func(context.Context, ProtectedWorldIntent) error {
		return func(call context.Context, item ProtectedWorldIntent) error {
			if item.Route != route || item.Envelope.ID() != expected || item.Revision != 3 {
				t.Fatal("claimed protected envelope was not exact")
			}
			checkStatus(expected, "publishing")
			if producer == nil {
				return ErrUnknown
			}
			witnessRoute, err := worldSubs.Observe(call, route)
			if err != nil || !witnessRoute.Enabled || witnessRoute.Revision != 4 {
				t.Fatal("owned producer did not confirm the independent audience revision", err)
			}
			*body, err = publication.Encode(item.Envelope)
			if err != nil {
				return err
			}
			_, err = producer.Publish(currentTopic, *body)
			return err
		}
	}
	expectWire := func(body []byte) {
		t.Helper()
		kind, frame, err := socket.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			t.Fatal("formal protected WSS did not receive a frame", err)
		}
		out, err := protocol.NewJSONReplyDecoder(frame).Decode()
		if err != nil || out == nil || out.Push == nil || out.Push.Channel != currentTopic || out.Push.Pub == nil ||
			string(out.Push.Pub.Data) != string(body) {
			t.Fatal("formal protected WSS did not receive the exact claimed envelope", err)
		}
	}
	var knownBody []byte
	err = appender.PublishClaim(ctx, winner, publish(newID, &knownBody))
	if producer != nil {
		if err != nil {
			t.Fatal("owned protected producer did not confirm the exact attempt", err)
		}
		checkStatus(newID, "broker-confirmed")
		expectWire(knownBody)
		t.Log("The owned TLS broker confirmation and formal WSS receipt were verified independently")
	} else if !errors.Is(err, ErrUnknown) {
		t.Fatal("an unavailable broker was incorrectly confirmed", err)
	} else {
		checkStatus(newID, "publishing")
	}
	if err := appender.PublishClaim(ctx, &copyOfWinner, func(context.Context, ProtectedWorldIntent) error {
		t.Fatal("a copied protected handoff entered the broker twice")
		return ErrUnknown
	}); !errors.Is(err, ErrNotClaimable) {
		t.Fatal("a copied protected handoff did not fail closed", err)
	}
	if _, err := appender.Pending(ctx, route, newID); !errors.Is(err, ErrNotClaimable) {
		t.Fatal("protected claimed record still appeared pending", err)
	}
	unreported := post(path, issued.Token, "unreported-broker-key", payload, http.StatusAccepted)
	var unreportedReceipt struct {
		ID string `json:"messageId"`
	}
	if err := json.Unmarshal(unreported, &unreportedReceipt); err != nil || unreportedReceipt.ID == "" {
		t.Fatal("could not prepare unreported test receipt")
	}
	unknownID, err := message.ParseID(unreportedReceipt.ID)
	if err != nil {
		t.Fatal(err)
	}
	unknownScope, stopUnknown := context.WithTimeout(ctx, 700*time.Millisecond)
	defer stopUnknown()
	unknownClaim, err := appender.ClaimOnce(unknownScope, route, unknownID, "owned-unreported")
	if err != nil {
		t.Fatal(err)
	}
	var unknownBody []byte
	if err := appender.PublishClaim(ctx, unknownClaim, func(call context.Context, i ProtectedWorldIntent) error {
		if err := publish(unknownID, &unknownBody)(call, i); producer != nil && err != nil {
			t.Fatal("the owned unreported witness broker did not accept the frame", err)
		}
		return ErrUnknown
	}); !errors.Is(err, ErrUnknown) {
		t.Fatal("ambiguous broker result was treated as confirmed", err)
	}
	checkStatus(unknownID, "publishing")
	if producer != nil {
		awaitOwnedStreamRecord(t, ctx, messageTable, func(record stream.Record) bool {
			wake, ok, err := DecodeProtectedWorldWake(record)
			if err != nil {
				t.Fatal(err)
			}
			if !ok || wake.MessageID != unknownID {
				return false
			}
			if confirmed, err := appender.ConfirmedWorldWake(ctx, wake); err != nil || confirmed {
				t.Fatal("a frame with a lost broker response was eligible for checkpoint advancement", err)
			}
			if last, err := appender.ProcessProtectedWorldPage(ctx, route, "owned-no-replay", "", []stream.Record{record}, host.DispatchProtected); !errors.Is(err, ErrNotClaimable) || last != "" {
				t.Fatal("an uncertain broker outcome allowed the shard cursor to pass", err)
			}

			return true
		})
	}
	if _, err := appender.ClaimOnce(ctx, route, unknownID, "owned-retry"); !errors.Is(err, ErrNotClaimable) {
		t.Fatal("an unconfirmed broker attempt could be blindly reclaimed", err)
	}
	if producer != nil {
		expectWire(unknownBody)
	}
	<-unknownScope.Done()
	if _, err := appender.RecoverExpiredClaim(ctx, route, unknownID, "owned-no-replay"); !errors.Is(err, ErrNotClaimable) {
		t.Fatal("an expired, unconfirmed publishing marker could be recovered as a reservation", err)
	}
	abandoned := post(path, issued.Token, "abandoned-before-broker", payload, http.StatusAccepted)
	var abandonedReceipt struct {
		ID string `json:"messageId"`
	}
	if err := json.Unmarshal(abandoned, &abandonedReceipt); err != nil || abandonedReceipt.ID == "" {
		t.Fatal("could not prepare abandoned reservation")
	}
	abandonedID, err := message.ParseID(abandonedReceipt.ID)
	if err != nil {
		t.Fatal(err)
	}
	short, releaseShort := context.WithTimeout(ctx, 400*time.Millisecond)
	oldClaim, err := appender.ClaimOnce(short, route, abandonedID, "owned-abandoned")
	if err != nil {
		releaseShort()
		t.Fatal(err)
	}
	if _, err := appender.RecoverExpiredClaim(ctx, route, abandonedID, "owned-too-early"); !errors.Is(err, ErrNotClaimable) {
		releaseShort()
		t.Fatal("unexpired reservation was replaced", err)
	}
	<-short.Done()
	releaseShort()
	recovered, err := appender.RecoverExpiredClaim(ctx, route, abandonedID, "owned-replacement")
	if err != nil {
		t.Fatal("never-started reservation could not be recovered", err)
	}
	if err := appender.PublishClaim(ctx, oldClaim, func(context.Context, ProtectedWorldIntent) error {
		t.Fatal("old reservation reached the broker after recovery")
		return ErrUnknown
	}); !errors.Is(err, ErrNotClaimable) {
		t.Fatal("old reservation failed to fence", err)
	}
	var recoveredBody []byte
	err = appender.PublishClaim(ctx, recovered, publish(abandonedID, &recoveredBody))
	if producer != nil {
		if err != nil {
			t.Fatal("recovered reservation did not dispatch", err)
		}
		expectWire(recoveredBody)
		checkStatus(abandonedID, "broker-confirmed")
	} else if !errors.Is(err, ErrUnknown) {
		t.Fatal("recovered claim without a broker was confirmed", err)
	}
	reads := guarded.coherent.Load()
	revokeRevision.Store(4)
	guarded.uncertain.Store(true)
	guarded.intercept.Store(true)
	uncertain := post(path, issued.Token, "new-grant-key", payload, http.StatusForbidden)
	if guarded.coherent.Load() != reads+1 || guarded.uncertain.Load() || strings.Contains(string(uncertain), newReceipt.ID) {
		t.Fatal("ambiguous response reused a receipt without a coherent current route grant")
	}
	if err := setSendGrant(ctx, 5, true); err != nil {
		t.Fatal("could not confirm the send grant for the isolated binding fence")
	}
	actorAccepted := post(path, issued.Token, "actor-fence-key", payload, http.StatusAccepted)
	var actorReceipt struct {
		ID string `json:"messageId"`
	}
	if err := json.Unmarshal(actorAccepted, &actorReceipt); err != nil || actorReceipt.ID == "" {
		t.Fatal("could not prepare the exact committed binding probe")
	}
	actorID, err := message.ParseID(actorReceipt.ID)
	if err != nil {
		t.Fatal(err)
	}
	next := actor
	next.Generation++
	next.Revision++
	seedActor(next)
	if _, err := appender.Pending(ctx, route, actorID); err != nil {
		t.Fatal("the independent route grant unexpectedly changed in the binding probe", err)
	}
	if c, err := appender.ClaimOnce(ctx, route, actorID, "owned-stale-sender"); !errors.Is(err, ErrNotClaimable) || c != nil {
		t.Fatal("a retired sender granted a protected handoff", err)
	}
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

func cognitoConfigForLocalHost(token *emulatorAccessToken, issuer string) cognito.Config {
	return cognito.Config{Issuer: issuer, ClientID: token.clientID, RequiredScopes: []string{testCognitoScope}, MaxKeyAge: 2 * time.Minute}
}
