package dynamo

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

type protectedCodec struct {
	name    string
	kind    int
	encoder protocol.CommandEncoder
	decoder func([]byte) protocol.ReplyDecoder
}

type protectedWireReadCounts struct {
	*protectedWriteBarrier
	point          atomic.Int64
	sealed         atomic.Int64
	delayNext      atomic.Bool
	lateObserved   atomic.Bool
	invalidRequest atomic.Bool
	pairMu         sync.Mutex
	pair           [2][3]string
}

func (b *protectedWireReadCounts) GetItem(ctx context.Context, input *dynamodb.GetItemInput, opt ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	b.point.Add(1)
	return b.Client.GetItem(ctx, input, opt...)
}

func (b *protectedWireReadCounts) TransactGetItems(ctx context.Context, input *dynamodb.TransactGetItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error) {
	if len(input.TransactItems) != 2 {
		b.invalidRequest.Store(true)
		return nil, identity.ErrUnavailable
	}
	var pair [2][3]string
	for i, item := range input.TransactItems {
		if item.Get == nil || len(item.Get.Key) != 2 {
			b.invalidRequest.Store(true)
			return nil, identity.ErrUnavailable
		}
		pair[i] = [3]string{aws.ToString(item.Get.TableName), getString(item.Get.Key, "pk"), getString(item.Get.Key, "sk")}
	}
	b.pairMu.Lock()
	if b.pair == ([2][3]string{}) {
		b.pair = pair
	}
	if pair != b.pair {
		b.invalidRequest.Store(true)
	}
	b.pairMu.Unlock()

	if len(opts) != 0 {
		b.sealed.Add(1)
		var settings dynamodb.Options
		for _, apply := range opts {
			apply(&settings)
		}
		deadline, bounded := ctx.Deadline()
		if !bounded || time.Until(deadline) > time.Second || settings.Retryer == nil ||
			settings.Retryer.MaxAttempts() != 1 || settings.RetryMaxAttempts != 1 {
			b.invalidRequest.Store(true)
			return nil, identity.ErrUnavailable
		}
	}
	out, err := b.protectedWriteBarrier.TransactGetItems(ctx, input, opts...)
	if err == nil && out != nil && b.delayNext.CompareAndSwap(true, false) {
		// The owned real read completed, but this response arrives after the
		// authorization budget. No canceled response may become a grant.
		// 自主管理的真实读取已完成，但响应到达时权限预算已超时，不能变成授权。
		<-ctx.Done()
		b.lateObserved.Store(errors.Is(ctx.Err(), context.DeadlineExceeded))
	}
	return out, err
}

func TestDynamoDBLocalProtectedSessionFreshWorldSubscriptions(t *testing.T) {
	if os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires dedicated pinned DynamoDB Local fixture")
	}
	codecs := []protectedCodec{
		{"centrifuge-json", websocket.TextMessage, protocol.NewJSONCommandEncoder(), func(b []byte) protocol.ReplyDecoder { return protocol.NewJSONReplyDecoder(b) }},
		{"centrifuge-protobuf", websocket.BinaryMessage, protocol.NewProtobufCommandEncoder(), func(b []byte) protocol.ReplyDecoder { return protocol.NewProtobufReplyDecoder(b) }},
	}
	for _, codec := range codecs {
		t.Run(codec.name, func(t *testing.T) {
			testProtectedWorldWire(t, codec)
		})
	}
}

func testProtectedWorldWire(t *testing.T, codec protectedCodec) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	table := localfixture.Table(t, ctx, client)
	tenant, _ := channel.ParseTenantID("authority-tenant")
	foreign, _ := channel.ParseTenantID("foreign-tenant")
	world, _ := channel.ParseWorldID("authority-world")
	otherWorld, _ := channel.ParseWorldID("foreign-world")
	account, _ := identity.ParseUserID("authority-account")
	character, _ := message.ParseID("authority-character")
	issuer, _ := message.ParseID("nexvox-fixture")
	audience, _ := message.ParseID("nexvox-chat-fixture")
	bound := identity.ProtectedActor{Tenant: tenant, Account: account, Character: character, World: world, Generation: 1, Revision: 1}
	bindingKey := protectedBindingKey(tenant, account)
	validUntil := time.Now().Add(time.Minute)
	seed := func(ctx context.Context, actor identity.ProtectedActor) error {
		item := protectedActorItem(actor)
		item["pk"], item["sk"], item["schema"] = bindingKey["pk"], bindingKey["sk"], protectedS(bindingSchema)
		item["active"], item["valid_ns"] = &types.AttributeValueMemberBOOL{Value: true}, protectedInt(validUntil.UnixNano())
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: item})
		return err
	}
	if err := seed(ctx, bound); err != nil {
		t.Fatal(err)
	}
	var rotateOnRead, cutover atomic.Bool
	var reads, policyCalls atomic.Int64
	barrier := &protectedWriteBarrier{
		Client: client,
		beforeRead: func(ctx context.Context) error {
			reads.Add(1)
			if !rotateOnRead.CompareAndSwap(true, false) {
				return nil
			}
			next := bound
			next.Generation++
			err := seed(ctx, next)
			cutover.Store(err == nil)
			return err
		},
	}
	wireReads := &protectedWireReadCounts{protectedWriteBarrier: barrier}
	authority, err := NewSessionAuthority(table, wireReads)
	if err != nil {
		t.Fatal(err)
	}
	verifier, credential := signedProtectedCredential(t)
	sessions, err := identity.NewProtectedSessions(protectedAccountFixture{verifier, tenant, account}, authority, identity.SessionConfig{
		Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: 25 * time.Second, Timeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	bearer, _, err := sessions.Exchange(ctx, credential, character)
	if err != nil {
		t.Fatal("failed expected protected fixture exchange")
	}
	wireReads.point.Store(0)
	key := func(tid channel.TenantID, wid channel.WorldID, room string) channel.WorldChannelKey {
		c, err := channel.ParseChannelID(room)
		if err != nil {
			t.Fatal(err)
		}
		k, err := channel.NewWorldChannelKey(tid, wid, c)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	public, next := key(tenant, world, "one"), key(tenant, world, "two")
	foreignAlias, otherWorldAlias := key(foreign, world, "one"), key(tenant, otherWorld, "one")
	rt, err := adapter.New(adapter.Config{
		ProtectedWorld: &adapter.ProtectedWorldConfig{
			Bind: sessions.Bind,
			Authorize: func(_ context.Context, actor identity.ProtectedActor, key channel.WorldChannelKey) error {
				policyCalls.Add(1)
				if actor != bound || (key != public && key != next) {
					return identity.ErrUnauthenticated
				}
				return nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := rt.Shutdown(stop); err != nil {
			t.Error(err)
		}
	})
	server := httptest.NewUnstartedServer(rt)
	if addr, ok := server.Listener.Addr().(*net.TCPAddr); !ok || !addr.IP.IsLoopback() {
		server.Close()
		t.Fatal("fixture listener is not loopback")
	}
	server.Start()
	t.Cleanup(server.Close)
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	dialer := websocket.Dialer{HandshakeTimeout: time.Second, Subprotocols: []string{codec.name}}
	conn, _, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if conn.Subprotocol() != codec.name {
		t.Fatal("wrong negotiated subprotocol")
	}
	conn.SetReadLimit(64 * 1024)
	deadline, _ := ctx.Deadline()
	if err := conn.SetReadDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetWriteDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	var last protocol.ReplyDecoder
	read := func() *protocol.Reply {
		t.Helper()
		for {
			if last != nil {
				got, err := last.Decode()
				if !errors.Is(err, io.EOF) {
					if got == nil || err != nil {
						t.Fatal("invalid native reply")
					}
					return got
				}
			}
			kind, b, err := conn.ReadMessage()
			if err != nil || kind != codec.kind {
				t.Fatal("missing native frame")
			}
			last = codec.decoder(b)
		}
	}
	exchange := func(command *protocol.Command) *protocol.Reply {
		t.Helper()
		b, err := codec.encoder.Encode(command)
		if err != nil || conn.WriteMessage(codec.kind, b) != nil {
			t.Fatal("failed native command")
		}
		got := read()
		if got.Id != command.Id {
			t.Fatal("unexpected frame before native reply")
		}
		return got
	}
	subscribe := func(id uint32, route channel.WorldChannelKey, allowed bool) {
		t.Helper()
		topic, err := adapter.WorldTopic(route)
		if err != nil {
			t.Fatal(err)
		}
		res := exchange(&protocol.Command{Id: id, Subscribe: &protocol.SubscribeRequest{Channel: topic}})
		if allowed {
			if res.Error != nil || res.Subscribe == nil || res.Subscribe.Recoverable || res.Subscribe.Recovered || len(res.Subscribe.Publications) != 0 {
				t.Fatal("expected ordinary live-only subscription")
			}
		} else if res.Error == nil || res.Error.Code != upstream.ErrorPermissionDenied.Code || res.Subscribe != nil {
			t.Fatal("denied scope returned a subscription or wrong error")
		}
	}
	connection := exchange(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: bearer.Reveal()}})
	if connection.Error != nil || connection.Connect == nil || reads.Load() != 1 || wireReads.point.Load() != 1 ||
		wireReads.sealed.Load() != 0 || wireReads.invalidRequest.Load() {
		t.Fatal("opaque CONNECT did not verify once")
	}
	subscribe(2, public, true)
	subscribe(3, foreignAlias, false)
	subscribe(4, otherWorldAlias, false)
	if reads.Load() != 2 || wireReads.point.Load() != 1 || wireReads.sealed.Load() != 1 ||
		policyCalls.Load() != 1 || wireReads.invalidRequest.Load() {
		t.Fatal("foreign scope reached authority or positive scope skipped its gate")
	}
	if err := rt.Publish(ctx, public, []byte(`{"marker":"disabled"}`)); err == nil {
		t.Fatal("protected fresh admission unexpectedly enabled fanout")
	}
	wireReads.delayNext.Store(true)
	subscribe(5, next, false)
	if !wireReads.lateObserved.Load() || reads.Load() != 3 || wireReads.point.Load() != 1 ||
		wireReads.sealed.Load() != 2 || policyCalls.Load() != 1 || wireReads.invalidRequest.Load() {
		t.Fatal("late real response was not denied exactly once without discovery fallback")
	}
	rotateOnRead.Store(true)
	subscribe(6, next, false)
	if !cutover.Load() || reads.Load() != 4 || wireReads.point.Load() != 1 || wireReads.sealed.Load() != 3 ||
		policyCalls.Load() != 1 || wireReads.invalidRequest.Load() {
		t.Fatal("fresh same-world subscription did not deny current authority cutover")
	}
}
