package dynamo

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	upstream "github.com/centrifugal/centrifuge"
	sdk "github.com/centrifugal/centrifuge-go"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"
	"github.com/redis/rueidis"

	"github.com/lqepoch/nexvox/internal/app/durablehistory"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	realtime "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/service/history"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

func TestAWSEmulatorProtectedNativeWorldRecoveryFloor(t *testing.T) {
	binary := os.Getenv("NEXVOX_DYNAMO_VALKEY_SERVER")
	if binary == "" || os.Getenv(localfixture.AWSEmulatorDirEnv) == "" {
		t.Skip("requires signed AWS Emulator and the owned TLS Valkey executable")
	}
	ctx, stop := context.WithTimeout(t.Context(), 19*time.Second)
	defer stop()
	client, closeDynamo, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeDynamo)
	table := localfixture.Table(t, ctx, client)
	tenant, _ := channel.ParseTenantID("owned-replay-tenant")
	world, _ := channel.ParseWorldID("owned-replay-world")
	room, _ := channel.ParseChannelID("room")
	route, _ := channel.NewWorldChannelKey(tenant, world, room)
	account, _ := identity.ParseUserID("owned-replay-account")
	character, _ := message.ParseID("owned-replay-character")
	issuer, _ := message.ParseID("owned-replay-issuer")
	aud, _ := message.ParseID("owned-replay-audience")
	actor := identity.ProtectedActor{Tenant: tenant, World: world, Account: account, Character: character, Generation: 1, Revision: 1}
	key := protectedBindingKey(tenant, account)
	row := protectedActorItem(actor)
	row["pk"], row["sk"], row["schema"] = key["pk"], key["sk"], protectedS(bindingSchema)
	row["active"], row["valid_ns"] = &types.AttributeValueMemberBOOL{Value: true}, protectedInt(time.Now().Add(time.Minute).UnixNano())
	if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: row}); err != nil {
		t.Fatal(err)
	}
	grant, err := NewProtectedWorldGrantOwner(table, route, WorldGrantSubscribe, client)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := grant.Set(ctx, 0, true); err != nil {
		t.Fatal(err)
	}
	store, err := NewSessionAuthority(table, client)
	if err != nil {
		t.Fatal(err)
	}
	v, signed := signedProtectedCredential(t)
	sessions, err := identity.NewProtectedSessions(protectedAccountFixture{v, tenant, account}, store,
		identity.SessionConfig{Tenant: tenant, Issuer: issuer, Audience: aud, Lifetime: 30 * time.Second, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	issueSession := func() (string, identity.SessionReference) {
		t.Helper()
		bearer, _, err := sessions.Exchange(ctx, signed, character)
		if err != nil {
			t.Fatal(err)
		}
		ref, err := sessions.Bind(ctx, bearer.Reveal())
		if err != nil {
			t.Fatal(err)
		}
		return bearer.Reveal(), ref
	}
	bearer, ref := issueSession()
	foreignBearer, _ := issueSession()
	policy, err := NewProtectedWorldSubscription(table, client)
	if err != nil {
		t.Fatal(err)
	}
	viewer, err := worldruntime.StartAudience(ctx, route, policy.Observe,
		worldruntime.AudienceConfig{Refresh: 100 * time.Millisecond, Timeout: 300 * time.Millisecond, Lease: 900 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	registry, err := store.NewReadOnlyLocalRegistry(tenant, sessionregistry.Config{
		GlobalLimit: 12, PerUserLimit: 8, ConcurrentNotify: 2, Timeout: time.Second,
		RetryDelay: 100 * time.Millisecond, FreshnessLease: 5 * time.Second, Now: time.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	broker := launchOwnedProtectedClaimBroker(t, ctx, binary)
	adapter, err := realtime.New(realtime.Config{ProtectedWorld: &realtime.ProtectedWorldConfig{
		Admit: func() (context.Context, func(), bool) { return ctx, func() {}, ctx.Err() == nil },
		Bind:  sessions.Bind, Authorize: policy.Authorize, Audience: viewer, LocalRegistry: registry, LocalBroker: broker.profile,
		NativeWorldRecovery: &realtime.OwnedNativeRecoveryConfig{Route: route},
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := adapter.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	server := httptest.NewTLSServer(adapter)
	t.Cleanup(server.Close)
	config := server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	config.MinVersion = tls.VersionTLS13
	wait := func(revision uint64) {
		t.Helper()
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for viewer.Revision(route) != revision {
			select {
			case <-tick.C:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	publish := func(name string, revision uint64) {
		t.Helper()
		id, _ := message.ParseID(name)
		env, _ := message.NewEnvelope(id, "owned-world-native-recovery", time.Now())
		if err := adapter.PublishProtectedAudienceAtRevision(ctx, route, revision, env); err != nil {
			t.Fatal(err)
		}
	}
	exchange := func(socket *websocket.Conn, wire protocol.Type, cmd *protocol.Command) *protocol.Reply {
		t.Helper()
		enc, kind := protocol.CommandEncoder(protocol.NewJSONCommandEncoder()), websocket.TextMessage
		if wire == protocol.TypeProtobuf {
			enc, kind = protocol.NewProtobufCommandEncoder(), websocket.BinaryMessage
		}
		out, err := enc.Encode(cmd)
		if err != nil || socket.WriteMessage(kind, out) != nil {
			t.Fatal("native recovery command was not sent")
		}
		_ = socket.SetReadDeadline(time.Now().Add(2 * time.Second))
		gotKind, incoming, err := socket.ReadMessage()
		if err != nil || gotKind != kind {
			t.Fatalf("native recovery wire reply missing for command %d: %v", cmd.Id, err)
		}
		dec := protocol.ReplyDecoder(protocol.NewJSONReplyDecoder(incoming))
		if wire == protocol.TypeProtobuf {
			dec = protocol.NewProtobufReplyDecoder(incoming)
		}
		reply, err := dec.Decode()
		if err != nil || reply == nil || reply.Id != cmd.Id {
			t.Fatal("native recovery wire reply mismatched the command")
		}
		return reply
	}
	open := func(wire protocol.Type, bearer string) *websocket.Conn {
		t.Helper()
		d := websocket.Dialer{TLSClientConfig: config, HandshakeTimeout: time.Second, Subprotocols: []string{"centrifuge-" + string(wire)}}
		socket, _, err := d.DialContext(ctx, "wss"+strings.TrimPrefix(server.URL, "https"), nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = socket.Close() })
		if reply := exchange(socket, wire, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: bearer}}); reply.Error != nil || reply.Connect == nil {
			t.Fatal("owned protected session did not connect")
		}
		return socket
	}
	wait(1)
	topic, _ := worldruntime.AudienceTopic(route, 1)
	var oldTicket, oldEpoch string
	for _, wire := range []protocol.Type{protocol.TypeJSON, protocol.TypeProtobuf} {
		publish("owned-floor-"+string(wire), 1)
		first := open(wire, bearer)
		res := exchange(first, wire, &protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topic}})
		if res.Error != nil || res.Subscribe == nil || res.Subscribe.Epoch == "" || res.Subscribe.Offset == 0 || len(res.Subscribe.Publications) != 0 {
			t.Fatal("plain protected subscription did not observe a clean beginning")
		}
		ticket, err := adapter.IssueOwnedWorldRecoveryFloor(ctx, ref)
		if err != nil || ticket == "" {
			t.Fatal("could not issue an authorized body-free native recovery floor", err)
		}
		_ = first.Close()
		label := "owned-recovered-" + string(wire)
		publish(label, 1)
		try := func(token, ticket, epoch string, offset uint64, yes bool) {
			t.Helper()
			fresh := open(wire, token)
			defer fresh.Close()
			reply := exchange(fresh, wire, &protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{
				Channel: topic, Token: ticket, Recover: true, Epoch: epoch, Offset: offset,
			}})
			if !yes {
				if reply.Error == nil || reply.Subscribe != nil {
					t.Fatal("unauthorized native resume did not fail closed")
				}
				return
			}
			if reply.Error != nil || reply.Subscribe == nil || !reply.Subscribe.Recovered || len(reply.Subscribe.Publications) != 1 ||
				!bytes.Contains(reply.Subscribe.Publications[0].Data, []byte(label)) {
				t.Fatalf("the exact protected frame was not recovered over %s", wire)
			}
			history := exchange(fresh, wire, &protocol.Command{Id: 3, History: &protocol.HistoryRequest{
				Channel: topic, Limit: 1, Since: &protocol.StreamPosition{Epoch: epoch, Offset: offset},
			}})
			if history.Error != nil || history.History == nil || len(history.History.Publications) != 1 ||
				!bytes.Contains(history.History.Publications[0].Data, []byte(label)) {
				t.Fatalf("the exact protected history page was not served over %s", wire)
			}
			below := exchange(fresh, wire, &protocol.Command{Id: 4, History: &protocol.HistoryRequest{
				Channel: topic, Limit: 1, Since: &protocol.StreamPosition{Epoch: epoch, Offset: offset - 1},
			}})
			if below.Error == nil || below.History != nil {
				t.Fatal("protected native history bypassed its authorized lower bound")
			}
			if wire == protocol.TypeJSON {
				const sweep = 66
				for i := range sweep {
					publish(fmt.Sprintf("owned-history-over-limit-%d", i), 1)
				}
				_ = fresh.SetReadDeadline(time.Now().Add(3 * time.Second))
				seen := 0
				for seen < sweep {
					kind, raw, err := fresh.ReadMessage()
					if err != nil || kind != websocket.TextMessage {
						t.Fatal("bounded history rollover publications did not reach the owned socket", err)
					}
					dec := protocol.NewJSONReplyDecoder(raw)
					for {
						next, err := dec.Decode()
						if errors.Is(err, io.EOF) {
							break
						}
						if err != nil || next == nil || next.Push == nil || next.Push.Channel != topic || next.Push.Pub == nil ||
							!bytes.Contains(next.Push.Pub.Data, []byte("owned-history-over-limit-")) {
							t.Fatal("an unexpected frame interrupted the owned rollover sequence", err)
						}
						seen++
					}
				}
				gap := exchange(fresh, wire, &protocol.Command{Id: 5, History: &protocol.HistoryRequest{
					Channel: topic, Limit: 1, Since: &protocol.StreamPosition{Epoch: epoch, Offset: offset},
				}})
				if gap.Error == nil || gap.Error.Code != upstream.ErrorUnrecoverablePosition.Code || gap.History != nil {
					t.Fatal("an authorized trimmed history cursor did not report a position gap")
				}
				t.Log("Owned native History distinguished an authorized trimmed position from permission denial")
			}
		}
		try(bearer, ticket, res.Subscribe.Epoch, res.Subscribe.Offset-1, false)
		try(bearer, ticket, "wrong-owned-epoch", res.Subscribe.Offset, false)
		try(foreignBearer, ticket, res.Subscribe.Epoch, res.Subscribe.Offset, false)
		try(bearer, ticket, res.Subscribe.Epoch, res.Subscribe.Offset, true)
		oldTicket, oldEpoch = ticket, res.Subscribe.Epoch
	}
	verifyOwnedWorldSnapshotSDK(t, ctx, client, table, route, actor, adapter, config, server.URL, bearer, ref)
	if _, err := grant.Set(ctx, 1, true); err != nil {
		t.Fatal(err)
	}
	wait(2)
	newTopic, _ := worldruntime.AudienceTopic(route, 2)
	changed := open(protocol.TypeJSON, bearer)
	for i, which := range []string{topic, newTopic} {
		reply := exchange(changed, protocol.TypeJSON, &protocol.Command{Id: uint32(3 + i), Subscribe: &protocol.SubscribeRequest{
			Channel: which, Token: oldTicket, Recover: true, Epoch: oldEpoch, Offset: 99,
		}})
		if reply.Error == nil || reply.Subscribe != nil {
			t.Fatal("the old recovery floor crossed its viewer revision")
		}
	}
	verifyOwnedProtectedBrokerEpochReplacement(t, ctx, broker, adapter, ref, route, newTopic, changed,
		func() *websocket.Conn { return open(protocol.TypeJSON, bearer) }, exchange)
	t.Log("Owned native JSON and Protobuf recovered one exact protected World frame without crossing session, epoch, offset or audience scope")
	t.Log("Owned native JSON and Protobuf History returned one contiguous authorized page and denied an older cursor")
}

func verifyOwnedWorldSnapshotSDK(t *testing.T, ctx context.Context, provider *dynamodb.Client, authority string,
	route channel.WorldChannelKey, actor identity.ProtectedActor, adapter *realtime.Adapter, tlsConfig *tls.Config,
	httpURL, bearer string, ref identity.SessionReference,
) {
	t.Helper()
	messages := localfixture.Table(t, ctx, provider)
	historyGrant, err := NewProtectedWorldGrantOwner(authority, route, WorldGrantHistory, provider)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := historyGrant.Set(ctx, 0, true); err != nil {
		t.Fatal(err)
	}
	sendGrant, err := NewProtectedWorldGrantOwner(authority, route, WorldGrantSend, provider)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sendGrant.Set(ctx, 0, true); err != nil {
		t.Fatal("could not provision the SDK fixture's independent writer grant", err)
	}
	repo, err := NewRepository(provider, messages)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := NewAudienceFencedProtectedWorldAppender(repo, authority)
	if err != nil {
		t.Fatal(err)
	}
	opened := time.Now()
	base, _ := message.ParseID("sdk-resync-base")
	overlap, _ := message.ParseID("sdk-resync-overlap")
	warm, _ := message.ParseID("sdk-resync-warm")
	accept := func(call context.Context, ref identity.SessionReference, id message.ID, at time.Time) error {
		proof, err := ref.WorldSendFence(call, route)
		if err != nil {
			return err
		}
		envelope, err := message.NewEnvelope(id, "owned SDK snapshot", at)
		if err != nil {
			return err
		}
		_, err = writer.Append(call, proof, route, id.String(), envelope)
		return err
	}
	if err := accept(ctx, ref, base, opened); err != nil {
		t.Fatal(err)
	}
	baseEnvelope, _ := message.NewEnvelope(base, "owned SDK snapshot", opened)
	if err := adapter.PublishProtectedAudienceAtRevision(ctx, route, 1, baseEnvelope); err != nil {
		t.Fatal(err)
	}
	topic, _ := worldruntime.AudienceTopic(route, 1)
	address := strings.TrimPrefix(httpURL, "https://")
	endpoint := "wss" + strings.TrimPrefix(httpURL, "https") + "/connection/websocket"
	sdkConfig := sdk.Config{
		Token: bearer, TLSConfig: tlsConfig, ReadTimeout: 2 * time.Second,
		Proxy: func(*http.Request) (*url.URL, error) { return nil, nil },
		NetDialContext: func(call context.Context, network, destination string) (net.Conn, error) {
			if network != "tcp" || destination != address {
				return nil, errors.New("unexpected recovery fixture destination")
			}
			return (&net.Dialer{}).DialContext(call, "tcp4", address)
		},
	}
	client := sdk.NewJsonClient(endpoint, sdkConfig)
	defer client.Close()
	var attempts atomic.Uint64
	var stateReads atomic.Uint64
	var mu sync.Mutex
	var staged, original realtime.OwnedWorldSnapshot
	var stagedAttempt uint64
	seen := make(map[string]int)
	var duplicate int
	overlapSeen := make(chan struct{}, 1)
	warmSeen := make(chan struct{}, 1)
	failures := make(chan error, 8)
	fail := func(err error) {
		select {
		case failures <- err:
		default:
		}
	}
	attempts.Store(1)
	sub, err := client.NewSubscription(topic, sdk.SubscriptionConfig{
		GetState: func(sdk.SubscriptionGetStateEvent) (sdk.StreamPosition, error) {
			stateReads.Add(1)
			attempt := attempts.Load()
			value, err := adapter.PrepareOwnedWorldSnapshot(ctx, ref,
				func(call context.Context, exact identity.SessionReference, wanted channel.WorldChannelKey, revision uint64, through time.Time) (durablehistory.Page, error) {
					if wanted != route || revision != 1 {
						return durablehistory.Page{}, history.ErrNotFound
					}
					if err := accept(call, exact, overlap, through); err != nil {
						return durablehistory.Page{}, err
					}
					frame, _ := message.NewEnvelope(overlap, "owned SDK snapshot", through)
					if err := adapter.PublishProtectedAudienceAtRevision(call, route, revision, frame); err != nil {
						return durablehistory.Page{}, err
					}
					window := HistoryWindow{From: opened, Through: through}
					layout := HistoryLayout{Route: route, Epoch: 1, Shards: 4, AudienceRevision: revision}
					reader, err := NewOwnedWorldSnapshotReader(provider, authority, messages, exact, layout, window)
					if err != nil {
						return durablehistory.Page{}, err
					}
					return reader.Read(call, durablehistory.Request{Actor: history.Actor{Tenant: actor.Tenant, Subject: actor.Character.String()},
						Route: route, Window: history.Filter(window), PageSize: 8})
				})
			if err != nil {
				return sdk.StreamPosition{}, err
			}
			mu.Lock()
			defer mu.Unlock()
			if attempts.Load() != attempt {
				return sdk.StreamPosition{}, sdk.ErrUnauthorized
			}
			staged, original, stagedAttempt = value, value, attempt
			return sdk.StreamPosition{Epoch: value.Position.Epoch, Offset: value.Position.Offset}, nil
		},
		GetToken: func(sdk.SubscriptionTokenEvent) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			if stagedAttempt != attempts.Load() || staged.Ticket() == "" {
				return "", sdk.ErrUnauthorized
			}
			return staged.Ticket(), nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	sub.OnError(func(e sdk.SubscriptionErrorEvent) { fail(e.Error) })
	sub.OnSubscribed(func(e sdk.SubscribedEvent) {
		mu.Lock()
		defer mu.Unlock()
		if !e.WasRecovering || !e.Recovered || e.StreamPosition == nil || staged.Position.Epoch != e.StreamPosition.Epoch ||
			stagedAttempt != attempts.Load() {
			fail(errors.New("stale or unqualified SDK resynchronization"))
			return
		}
		for _, message := range staged.Messages {
			seen[message.ID().String()]++
		}
		staged.Messages = nil
	})
	sub.OnPublication(func(e sdk.PublicationEvent) {
		mu.Lock()
		defer mu.Unlock()
		if stagedAttempt != attempts.Load() {
			return
		}
		var record struct {
			ID string `json:"message_id"`
		}
		if err := json.Unmarshal(e.Data, &record); err != nil || record.ID == "" {
			fail(errors.New("invalid owned SDK publication"))
			return
		}
		if seen[record.ID] == 0 {
			seen[record.ID]++
		} else {
			duplicate++
		}
		switch record.ID {
		case overlap.String():
			select {
			case overlapSeen <- struct{}{}:
			default:
			}
		case warm.String():
			select {
			case warmSeen <- struct{}{}:
			default:
			}
		}
	})
	if err := sub.Subscribe(); err != nil {
		t.Fatal(err)
	}
	await := func(done <-chan struct{}) {
		t.Helper()
		select {
		case <-done:
		case err := <-failures:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if err := client.Connect(); err != nil {
		t.Fatal(err)
	}
	await(overlapSeen)
	if err := client.Disconnect(); err != nil {
		t.Fatal(err)
	}
	frame, _ := message.NewEnvelope(warm, "owned warm reconnect", time.Now())
	if err := adapter.PublishProtectedAudienceAtRevision(ctx, route, 1, frame); err != nil {
		t.Fatal(err)
	}
	if err := client.Connect(); err != nil {
		t.Fatal(err)
	}
	await(warmSeen)
	mu.Lock()
	valid := stateReads.Load() == 1 && seen[base.String()] == 1 && seen[overlap.String()] == 1 && seen[warm.String()] == 1 && duplicate == 1
	first := original
	mu.Unlock()
	if !valid {
		t.Fatal("SDK snapshot/replay overlap duplicated state or a warm reconnect fetched another snapshot")
	}
	client.Close()
	t.Log("Pinned Go SDK applied the authorized snapshot after subscribe, deduplicated the overlap and reconnected without a reload")

	checkStaleWorldSnapshotAttempt(t, ctx, endpoint, sdkConfig, topic, first)
}

func checkStaleWorldSnapshotAttempt(t *testing.T, ctx context.Context, endpoint string, cfg sdk.Config, topic string, first realtime.OwnedWorldSnapshot) {
	t.Helper()
	client := sdk.NewJsonClient(endpoint, cfg)
	defer client.Close()
	var attempt atomic.Uint64
	attempt.Store(1)
	var applied atomic.Int32
	entered := make(chan struct{}, 1)
	resume := make(chan struct{})
	defer func() {
		select {
		case <-resume:
		default:
			close(resume)
		}
	}()
	pubs := make(chan string, 4)
	failed := make(chan error, 1)
	sub, err := client.NewSubscription(topic, sdk.SubscriptionConfig{
		GetState: func(sdk.SubscriptionGetStateEvent) (sdk.StreamPosition, error) {
			return sdk.StreamPosition{Epoch: first.Position.Epoch, Offset: first.Position.Offset}, nil
		},
		GetToken: func(sdk.SubscriptionTokenEvent) (string, error) { return first.Ticket(), nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	sub.OnError(func(e sdk.SubscriptionErrorEvent) {
		select {
		case failed <- e.Error:
		default:
		}
	})
	sub.OnSubscribed(func(e sdk.SubscribedEvent) {
		if !e.Recovered {
			select {
			case failed <- errors.New("owned stale-attempt fixture did not recover"):
			default:
			}
			return
		}
		entered <- struct{}{}
		select {
		case <-ctx.Done():
			return
		case <-resume:
		}
		if attempt.Load() == 1 {
			applied.Add(int32(len(first.Messages)))
		}
	})
	sub.OnPublication(func(e sdk.PublicationEvent) {
		var body struct {
			ID string `json:"message_id"`
		}
		if err := json.Unmarshal(e.Data, &body); err != nil || body.ID == "" {
			select {
			case failed <- errors.New("owned stale-attempt fixture received an invalid publication"):
			default:
			}
			return
		}
		if attempt.Load() == 1 {
			applied.Add(1)
		}
		select {
		case pubs <- body.ID:
		default:
		}
	})
	if err := sub.Subscribe(); err != nil {
		t.Fatal(err)
	}
	if err := client.Connect(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case err := <-failed:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Invalidate after native subscribe succeeds but before the queued application callback applies state.
	// 原生订阅成功后、排队的应用回调应用状态前，使此次尝试失效。
	attempt.Store(2)
	close(resume)
	seen := make(map[string]bool)
	for len(seen) < 2 {
		select {
		case id := <-pubs:
			seen[id] = true
		case err := <-failed:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if applied.Load() != 0 || !seen["sdk-resync-overlap"] || !seen["sdk-resync-warm"] {
		t.Fatal("invalidated SDK attempt applied a staged snapshot or recovery data")
	}
	t.Log("Application gate ignored the held snapshot and queued native replay after the Go SDK attempt changed")
}

func verifyOwnedProtectedBrokerEpochReplacement(t *testing.T, ctx context.Context, broker ownedBrokerLaunch, adapter *realtime.Adapter,
	ref identity.SessionReference, route channel.WorldChannelKey, topic string, retained *websocket.Conn,
	open func() *websocket.Conn,
	exchange func(*websocket.Conn, protocol.Type, *protocol.Command) *protocol.Reply,
) {
	t.Helper()
	publish := func(tag string) error {
		id, _ := message.ParseID(tag)
		env, _ := message.NewEnvelope(id, tag, time.Now())
		return adapter.PublishProtectedAudienceAtRevision(ctx, route, 2, env)
	}
	if err := publish("before-owned-broker-restart"); err != nil {
		t.Fatal(err)
	}
	before := exchange(retained, protocol.TypeJSON, &protocol.Command{Id: 12, Subscribe: &protocol.SubscribeRequest{Channel: topic}})
	if before.Error != nil || before.Subscribe == nil || before.Subscribe.Epoch == "" {
		t.Fatal("could not establish the protected position on the original broker")
	}
	oldTicket, err := adapter.IssueOwnedWorldRecoveryFloor(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	broker.stop()
	started := time.Now()
	if err := publish("during-owned-broker-outage"); err == nil {
		t.Fatal("the owned publisher claimed confirmation while the broker was absent")
	}
	broker.start()
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(broker.ca)) {
		t.Fatal("could not reuse the exact fixture broker's TLS trust")
	}
	observe, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress: []string{broker.endpoint}, Username: "default", Password: broker.password,
		TLSConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}, ForceSingleClient: true, DisableCache: true,
	})
	if err != nil {
		t.Fatal("could not observe the replacement broker", err)
	}
	defer observe.Close()
	wire := "protected-world-claim-witness.client." + topic
	bounded, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		rows, err := observe.Do(bounded, observe.B().PubsubNumsub().Channel(wire).Build()).ToArray()
		if err == nil && len(rows) == 2 {
			name, nameErr := rows[0].ToString()
			count, countErr := rows[1].ToInt64()
			if nameErr == nil && countErr == nil && name == wire && count > 0 {
				break
			}
		}
		select {
		case <-bounded.Done():
			t.Fatal("no protected retained subscription on the replacement broker")
		case <-ticker.C:
		}
	}
	if err := publish("replacement-epoch-invalidation"); err != nil {
		t.Fatal(err)
	}
	readPush := func() *protocol.Push {
		t.Helper()
		_ = retained.SetReadDeadline(time.Now().Add(2 * time.Second))
		kind, data, err := retained.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			t.Fatal("old protected socket did not remain usable", err)
		}
		body, err := protocol.NewJSONReplyDecoder(data).Decode()
		if err != nil || body == nil || body.Push == nil || body.Push.Channel != topic {
			t.Fatal("old protected socket did not receive its exact channel event")
		}
		return body.Push
	}
	invalidated := readPush()
	if invalidated.Unsubscribe == nil || invalidated.Unsubscribe.Code != upstream.UnsubscribeCodeInsufficient || invalidated.Pub != nil {
		t.Fatal("broker epoch loss did not invalidate the original subscription without delivering the new-epoch body")
	}
	afterSub := exchange(retained, protocol.TypeJSON, &protocol.Command{Id: 13, Subscribe: &protocol.SubscribeRequest{Channel: topic}})
	if afterSub.Error != nil || afterSub.Subscribe == nil || afterSub.Subscribe.Epoch == "" ||
		afterSub.Subscribe.Epoch == before.Subscribe.Epoch || len(afterSub.Subscribe.Publications) != 0 {
		t.Fatal("same socket did not obtain a fresh protected subscription on the replacement epoch")
	}
	if err := publish("after-owned-broker-restart"); err != nil {
		t.Fatal(err)
	}
	delivered := readPush()
	if delivered.Pub == nil || !bytes.Contains(delivered.Pub.Data, []byte("after-owned-broker-restart")) {
		t.Fatal("resubscribed protected socket did not receive the exact replacement-broker frame")
	}
	after := time.Since(started)
	fresh := open()
	defer fresh.Close()
	out := exchange(fresh, protocol.TypeJSON, &protocol.Command{Id: 13, Subscribe: &protocol.SubscribeRequest{
		Channel: topic, Token: oldTicket, Recover: true, Epoch: before.Subscribe.Epoch, Offset: before.Subscribe.Offset,
	}})
	if out.Error != nil {
		if out.Error.Code != upstream.ErrorUnrecoverablePosition.Code {
			t.Fatal("old broker cursor did not report a safe replacement-epoch gap")
		}
	} else if out.Subscribe == nil || out.Subscribe.Recovered || len(out.Subscribe.Publications) != 0 ||
		out.Subscribe.Epoch == "" || out.Subscribe.Epoch == before.Subscribe.Epoch {
		t.Fatal("old broker cursor crossed the replacement epoch")
	}
	_ = fresh.Close()
	newTicket, err := adapter.IssueOwnedWorldRecoveryFloor(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if err := publish("owned-replay-after-epoch-replacement"); err != nil {
		t.Fatal(err)
	}
	newClient := open()
	defer newClient.Close()
	restored := exchange(newClient, protocol.TypeJSON, &protocol.Command{Id: 14, Subscribe: &protocol.SubscribeRequest{
		Channel: topic, Token: newTicket, Recover: true, Epoch: afterSub.Subscribe.Epoch, Offset: delivered.Pub.Offset,
	}})
	if restored.Error != nil || restored.Subscribe == nil || !restored.Subscribe.Recovered || len(restored.Subscribe.Publications) != 1 ||
		!bytes.Contains(restored.Subscribe.Publications[0].Data, []byte("owned-replay-after-epoch-replacement")) {
		t.Fatal("fresh authorization did not recover the exact replacement-epoch publication")
	}
	t.Logf("Retained protected WSS resubscribed after TLS broker epoch loss and received a fresh frame after %s; stale replay was denied and the new epoch recovered", after.Round(time.Millisecond))
}
