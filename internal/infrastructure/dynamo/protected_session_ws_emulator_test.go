package dynamo

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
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

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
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
	issued         atomic.Int64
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

type heldProtectedHTTPExchange struct {
	*identity.ProtectedSessions
	withhold  atomic.Bool
	confirmed atomic.Bool
}

func (h *heldProtectedHTTPExchange) Exchange(ctx context.Context, token string, character message.ID) (identity.SessionBearer, time.Time, error) {
	bearer, expiry, err := h.ProtectedSessions.Exchange(ctx, token, character)
	if err == nil && h.withhold.CompareAndSwap(true, false) {
		// Existing issuance has returned after the actual commit; only delivery is held.
		// 现有签发已在真实提交后返回；只延迟返回给调用方。
		h.confirmed.Store(true)
		<-ctx.Done()
	}
	return bearer, expiry, err
}

type protectedWireDirectory struct {
	*dynamodb.Client
	reads atomic.Int64
}

func (d *protectedWireDirectory) GetItem(ctx context.Context, input *dynamodb.GetItemInput, opt ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	d.reads.Add(1)
	return d.Client.GetItem(ctx, input, opt...)
}

func (b *protectedWireReadCounts) TransactWriteItems(ctx context.Context, input *dynamodb.TransactWriteItemsInput, opt ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	b.issued.Add(1)
	return b.protectedWriteBarrier.TransactWriteItems(ctx, input, opt...)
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
	_, wrongSignature := signedProtectedCredential(t)
	directory := localfixture.Table(t, ctx, client)
	directoryReads := &protectedWireDirectory{Client: client}
	resolver, err := NewCognitoBindingResolver(CognitoBindingConfig{
		Issuer: protectedFixtureIssuer, Tenant: tenant, Table: directory, Timeout: time.Second,
	}, directoryReads)
	if err != nil {
		t.Fatal(err)
	}
	sessions, err := identity.NewProtectedSessions(durableProtectedAccountFixture{verifier, resolver}, authority, identity.SessionConfig{
		Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: 25 * time.Second, Timeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	held := &heldProtectedHTTPExchange{ProtectedSessions: sessions}
	issue, err := httpapi.NewProtectedExchangeHandler(held, 2*time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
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
	mux := http.NewServeMux()
	mux.Handle(httpapi.ProtectedExchangePath, issue)
	mux.Handle("/connection/websocket", rt)
	server := httptest.NewUnstartedServer(mux)
	if addr, ok := server.Listener.Addr().(*net.TCPAddr); !ok || (!addr.IP.Equal(net.IPv4(127, 0, 0, 1)) && !addr.IP.Equal(net.IPv6loopback)) {
		server.Close()
		t.Fatal("fixture listener is not loopback")
	}
	server.Config.ReadHeaderTimeout = time.Second
	server.Config.ReadTimeout = 2 * time.Second
	server.Config.WriteTimeout = 3 * time.Second
	server.Config.IdleTimeout = 3 * time.Second
	server.Config.MaxHeaderBytes = 16 * 1024
	server.Start()
	t.Cleanup(server.Close)
	type exchangeReply struct {
		Token  string    `json:"sessionToken"`
		Expiry time.Time `json:"expiresAt"`
	}
	exchangeHTTP := func(token, body string, want int) exchangeReply {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+httpapi.ProtectedExchangePath, strings.NewReader(body))
		if err != nil {
			t.Fatal("construct protected exchange")
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal("perform protected exchange")
		}
		defer res.Body.Close()
		if res.StatusCode != want || res.Header.Get("Cache-Control") != "private, no-store" {
			t.Fatalf("exchange status %d, want %d, or missing no-store", res.StatusCode, want)
		}
		var value exchangeReply
		if want == http.StatusCreated {
			d := json.NewDecoder(io.LimitReader(res.Body, 2048))
			d.DisallowUnknownFields()
			if d.Decode(&value) != nil || value.Token == token || !value.Expiry.After(time.Now()) {
				t.Fatal("missing exact confirmed exchange")
			}
			bytes, err := base64.RawURLEncoding.Strict().DecodeString(value.Token)
			if err != nil || len(bytes) != 32 || base64.RawURLEncoding.EncodeToString(bytes) != value.Token {
				t.Fatal("issued credential has invalid wire representation")
			}
		} else {
			buf, err := io.ReadAll(io.LimitReader(res.Body, 2048))
			if err != nil || (want == http.StatusUnauthorized && (string(buf) != "{\"reason\":\"unauthenticated\",\"retry\":\"no_retry\"}\n" ||
				res.Header.Get("WWW-Authenticate") != "Bearer")) {
				t.Fatal("denial failed to conceal protected authority")
			}
			if strings.Contains(string(buf), "sessionToken") {
				t.Fatal("denial disclosed issuance")
			}
		}
		return value
	}
	validBody := `{"characterId":"` + character.String() + `"}`
	exchangeHTTP(credential, `{"characterId":"authority-character","tenant":"override"}`, http.StatusBadRequest)
	exchangeHTTP(wrongSignature, validBody, http.StatusUnauthorized)
	if directoryReads.reads.Load() != 0 || wireReads.point.Load() != 0 || wireReads.issued.Load() != 0 {
		t.Fatal("unverified request reached provider")
	}
	exchangeHTTP(credential, validBody, http.StatusUnauthorized)
	if directoryReads.reads.Load() != 1 || wireReads.point.Load() != 0 || wireReads.issued.Load() != 0 {
		t.Fatal("missing directory proceeded to issuance")
	}
	external := identity.IssuerSubject{Issuer: protectedFixtureIssuer, Subject: protectedFixtureSubject}
	directoryKey := cognitoBindingKey(external)
	directoryItem := map[string]types.AttributeValue{
		"pk": directoryKey["pk"], "sk": directoryKey["sk"], "schema": protectedS(cognitoBindingSchema),
		"issuer": protectedS(external.Issuer), "subject": protectedS(external.Subject), "tenant": protectedS(tenant.String()),
		"account": protectedS(account.String()), "active": &types.AttributeValueMemberBOOL{Value: true},
		"valid_ns": protectedInt(validUntil.UnixNano()),
	}
	if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(directory), Item: directoryItem}); err != nil {
		t.Fatal("provision actual directory")
	}
	exchangeHTTP(credential, `{"characterId":"different-character"}`, http.StatusUnauthorized)
	if directoryReads.reads.Load() != 2 || wireReads.point.Load() != 1 || wireReads.issued.Load() != 0 {
		t.Fatal("mismatched typed character issued a session")
	}
	issued := exchangeHTTP(credential, validBody, http.StatusCreated)
	if directoryReads.reads.Load() != 3 || wireReads.point.Load() != 2 || wireReads.issued.Load() != 1 {
		t.Fatal("confirmed issue did not use both exact provider tables")
	}
	wireReads.point.Store(0)
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/connection/websocket"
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
	connection := exchange(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: issued.Token}})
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
	held.withhold.Store(true)
	exchangeHTTP(credential, validBody, http.StatusServiceUnavailable)
	if !held.confirmed.Load() || wireReads.issued.Load() != 2 {
		t.Fatal("withheld response did not exercise the already confirmed issuer path")
	}
}
