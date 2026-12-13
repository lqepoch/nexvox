package dynamo

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	realtime "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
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
	broker := ownedProtectedClaimBroker(t, ctx, binary)
	adapter, err := realtime.New(realtime.Config{ProtectedWorld: &realtime.ProtectedWorldConfig{
		Admit: func() (context.Context, func(), bool) { return ctx, func() {}, ctx.Err() == nil },
		Bind:  sessions.Bind, Authorize: policy.Authorize, Audience: viewer, LocalRegistry: registry, LocalBroker: broker,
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
	t.Log("Owned native JSON and Protobuf recovered one exact protected World frame without crossing session, epoch, offset or audience scope")
	t.Log("Owned native JSON and Protobuf History returned one contiguous authorized page and denied an older cursor")
}
