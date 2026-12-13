package dynamo

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"strconv"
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
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/sessionrevocation"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/platform/protectedruntime"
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
	withholdWrite  atomic.Bool
	holdOwnerRead  atomic.Bool
	holdSealed     atomic.Bool
	sealedHeld     chan struct{}
	sealedRelease  chan struct{}
	sealedExit     chan struct{}
	ownerRead      chan struct{}
	ownerCanceled  chan error
	confirmedWrite atomic.Bool
	pairMu         sync.Mutex
	pair           [2][3]string
}

func (b *protectedWireReadCounts) GetItem(ctx context.Context, input *dynamodb.GetItemInput, opt ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	b.point.Add(1)
	out, err := b.Client.GetItem(ctx, input, opt...)
	if err == nil && out != nil && b.holdOwnerRead.CompareAndSwap(true, false) {
		// Hold a real successful binding read until its operation is canceled.
		// 暂缓真实成功的关联读取，直至其操作被取消。
		close(b.ownerRead)
		<-ctx.Done()
		b.ownerCanceled <- ctx.Err()
	}
	return out, err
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
	out, err := b.protectedWriteBarrier.TransactWriteItems(ctx, input, opt...)
	if err == nil && out != nil && b.withholdWrite.CompareAndSwap(true, false) {
		// The real emulator committed; only its successful result is withheld.
		// 真实模拟器已提交；仅暂不返回成功响应。
		b.confirmedWrite.Store(true)
		<-ctx.Done()
	}
	return out, err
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
	if err == nil && out != nil && len(opts) != 0 && b.holdSealed.CompareAndSwap(true, false) {
		// Hold the completed official read without honoring cancellation, under test control.
		// 由测试控制暂缓已完成的官方读取，故意不响应取消。
		close(b.sealedHeld)
		<-b.sealedRelease
		close(b.sealedExit)
	}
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
	emulated := ownedEmulatorAccessToken(t)
	codecs := []protectedCodec{
		{"centrifuge-json", websocket.TextMessage, protocol.NewJSONCommandEncoder(), func(b []byte) protocol.ReplyDecoder { return protocol.NewJSONReplyDecoder(b) }},
		{"centrifuge-protobuf", websocket.BinaryMessage, protocol.NewProtobufCommandEncoder(), func(b []byte) protocol.ReplyDecoder { return protocol.NewProtobufReplyDecoder(b) }},
	}
	for _, codec := range codecs {
		t.Run(codec.name, func(t *testing.T) {
			testProtectedWorldWire(t, codec, emulated, false, "", 0)
		})
	}
	t.Run("centrifuge-json-drain-timeout", func(t *testing.T) {
		testProtectedWorldWire(t, codecs[0], emulated, true, "", 0)
	})
	t.Run("named-tls-protobuf", func(t *testing.T) {
		testProtectedWorldWire(t, codecs[1], emulated, false, "nexvox-wss.test", 0)
	})
	t.Run("named-tls-protobuf-advertised-443", func(t *testing.T) {
		testProtectedWorldWire(t, codecs[1], emulated, false, "nexvox-wss.test", 443)
	})
}

func testProtectedWorldWire(t *testing.T, codec protectedCodec, emulated *emulatorAccessToken, expectDrainTimeout bool, directName string, advertisedPort uint16) {
	t.Helper()
	holdSealed := codec.kind == websocket.TextMessage
	drain, testBudget := 2*time.Second, 8*time.Second
	if expectDrainTimeout {
		drain = 500 * time.Millisecond
	} else if holdSealed {
		drain, testBudget = 13*time.Second, 19*time.Second
	}
	ctx, cancel := context.WithTimeout(t.Context(), testBudget)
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
	writer, err := NewProtectedGeneration(table, client, bound)
	if err != nil {
		t.Fatal(err)
	}
	principal, err := sessionregistry.NewPrincipal(tenant, account.String())
	if err != nil {
		t.Fatal(err)
	}
	revoker, err := sessionrevocation.New(writer, sessionrevocation.Config{
		AuthorityTimeout: time.Second, ReconcileTimeout: time.Second,
		Registry: sessionregistry.Config{GlobalLimit: 1, PerUserLimit: 1, ConcurrentNotify: 1,
			Timeout: time.Second, RetryDelay: time.Second, Now: time.Now},
	})
	if err != nil {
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
			result, err := revoker.Revoke(ctx, principal, bound.Generation)
			cutover.Store(err == nil && result.Evidence == sessionrevocation.AdvancedByThisCall &&
				result.Generation == bound.Generation+1)
			return err
		},
	}
	wireReads := &protectedWireReadCounts{protectedWriteBarrier: barrier,
		ownerRead: make(chan struct{}), ownerCanceled: make(chan error, 1),
		sealedHeld: make(chan struct{}), sealedRelease: make(chan struct{}), sealedExit: make(chan struct{})}
	releaseSealed := sync.OnceFunc(func() { close(wireReads.sealedRelease) })
	defer releaseSealed()
	authority, err := NewSessionAuthority(table, wireReads)
	if err != nil {
		t.Fatal(err)
	}
	fixtureIssuer, fixtureSubject := protectedFixtureIssuer, protectedFixtureSubject
	verifier, wrongSignature := signedProtectedCredential(t)
	var credential string
	if emulated != nil {
		fixtureIssuer, fixtureSubject = emulated.identity.Issuer, emulated.identity.Subject
		verifier, credential = emulated.verifier, emulated.token
	} else {
		verifier, credential = signedProtectedCredential(t)
	}
	directory := localfixture.Table(t, ctx, client)
	directoryReads := &protectedWireDirectory{Client: client}
	resolver, err := NewCognitoBindingResolver(CognitoBindingConfig{
		Issuer: fixtureIssuer, Tenant: tenant, Table: directory, Timeout: time.Second,
	}, directoryReads)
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
	recovered := key(tenant, world, "recovered")
	foreignAlias, otherWorldAlias := key(foreign, world, "one"), key(tenant, otherWorld, "one")
	var dnsNames []string
	if directName != "" {
		dnsNames = []string{directName, "other-wss.test"}
	}
	cert, localTrust := ownedProtectedTLS(t, dnsNames...)
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hostCtx, stopHost := context.WithCancel(ctx)
	defer stopHost()
	host, err := protectedruntime.Start(hostCtx, listener, protectedruntime.Config{
		Accounts: durableProtectedAccountFixture{verifier, resolver}, Sessions: authority,
		Session: identity.SessionConfig{Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: 25 * time.Second, Timeout: time.Second},
		Authorize: func(_ context.Context, actor identity.ProtectedActor, key channel.WorldChannelKey) error {
			policyCalls.Add(1)
			if actor != bound || (key != public && key != next && key != recovered) {
				return identity.ErrUnauthenticated
			}
			return nil
		},
		Certificate: cert, DirectTLSName: directName, AdvertisedHTTPSPort: advertisedPort, Exchange: 2 * time.Second, ReadHeader: time.Second, ReadRequest: 2 * time.Second,
		Write: 3 * time.Second, Idle: 3 * time.Second, Drain: drain,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopHost()
		if err := host.Wait(); err != nil && !(expectDrainTimeout && errors.Is(err, context.DeadlineExceeded)) {
			t.Error(err)
		}
	})
	target := host.Addr().String()
	endpoint, dialAddress := target, target
	var backendAuthority string
	if directName != "" {
		_, port, err := net.SplitHostPort(target)
		if err != nil {
			t.Fatal("invalid owned listener address")
		}
		backendAuthority = net.JoinHostPort(directName, port)
		endpoint, dialAddress = backendAuthority, backendAuthority
		if advertisedPort != 0 {
			explicit := strconv.Itoa(int(advertisedPort))
			if explicit == port {
				t.Fatal("advertised test port must differ from the owned listener")
			}
			dialAddress = net.JoinHostPort(directName, explicit)
			endpoint = dialAddress
			if advertisedPort == 443 {
				endpoint = directName
			}
		}
	}
	baseURL := "https://" + endpoint
	dialOwned := func(ctx context.Context, network, address string) (net.Conn, error) {
		if address != dialAddress {
			return nil, errors.New("unexpected protected fixture destination")
		}
		// Physically dial only the owned socket, never system DNS.
		// 只连接自有套接字，不访问系统 DNS。
		return (&net.Dialer{}).DialContext(ctx, network, target)
	}
	tlsClient := &tls.Config{RootCAs: localTrust, MinVersion: tls.VersionTLS13}
	httpTransport := &http.Transport{DialContext: dialOwned, TLSClientConfig: tlsClient}
	t.Cleanup(httpTransport.CloseIdleConnections)
	httpClient := &http.Client{Transport: httpTransport, Timeout: 4 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	type exchangeReply struct {
		Token  string    `json:"sessionToken"`
		Expiry time.Time `json:"expiresAt"`
	}
	exchangeHTTP := func(token, body string, want int, forwarded ...string) exchangeReply {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+httpapi.ProtectedExchangePath, strings.NewReader(body))
		if err != nil {
			t.Fatal("construct protected exchange")
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		for _, header := range forwarded {
			req.Header.Set(header, "local-fixture")
		}
		res, err := httpClient.Do(req)
		if err != nil {
			t.Fatal("perform protected exchange")
		}
		defer res.Body.Close()
		if res.TLS == nil || res.TLS.Version != tls.VersionTLS13 || res.StatusCode != want || res.Header.Get("Cache-Control") != "private, no-store" {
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
	if directName != "" {
		// These names are covered by the fixture certificate; reject at the server SNI boundary.
		// 以下名称均由测试证书覆盖，必须由服务端 SNI 边界拒绝。
		for _, tlsName := range []string{"other-wss.test", "127.0.0.1"} {
			probe := tls.Dialer{Config: &tls.Config{RootCAs: localTrust, MinVersion: tls.VersionTLS13, ServerName: tlsName}}
			conn, err := probe.DialContext(ctx, "tcp", target)
			if conn != nil {
				_ = conn.Close()
			}
			if err == nil {
				t.Fatal("named listener accepted unexpected or missing SNI")
			}
		}
		type authorityMismatch struct{ host, origin string }
		mismatches := []authorityMismatch{{host: target}, {origin: "https://other-wss.test"}}
		if advertisedPort != 0 {
			mismatches = append(mismatches, authorityMismatch{host: backendAuthority},
				authorityMismatch{origin: "https://" + backendAuthority})
		}
		if advertisedPort == 443 {
			mismatches = append(mismatches, authorityMismatch{host: dialAddress},
				authorityMismatch{origin: "https://" + dialAddress})
		}
		for _, mismatch := range mismatches {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+httpapi.ProtectedExchangePath, strings.NewReader(validBody))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+credential)
			req.Header.Set("Content-Type", "application/json")
			if mismatch.host != "" {
				req.Host = mismatch.host
			}
			if mismatch.origin != "" {
				req.Header.Set("Origin", mismatch.origin)
			}
			res, err := httpClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = res.Body.Close()
			if res.StatusCode != http.StatusForbidden || res.Header.Get("Cache-Control") != "private, no-store" {
				t.Fatal("named listener failed to reject foreign Host or Origin")
			}
		}
	}
	exchangeHTTP(credential, validBody, http.StatusForbidden, "Forwarded")
	exchangeHTTP(credential, validBody, http.StatusForbidden, "x-fOrWaRdEd-fixture")
	exchangeHTTP(credential, `{"characterId":"authority-character","tenant":"override"}`, http.StatusBadRequest)
	exchangeHTTP(wrongSignature, validBody, http.StatusUnauthorized)
	if directoryReads.reads.Load() != 0 || wireReads.point.Load() != 0 || wireReads.issued.Load() != 0 {
		t.Fatal("unverified request reached provider")
	}
	exchangeHTTP(credential, validBody, http.StatusUnauthorized)
	if directoryReads.reads.Load() != 1 || wireReads.point.Load() != 0 || wireReads.issued.Load() != 0 {
		t.Fatal("missing directory proceeded to issuance")
	}
	external := identity.IssuerSubject{Issuer: fixtureIssuer, Subject: fixtureSubject}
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
	wsURL := "wss://" + endpoint + "/connection/websocket"
	var socketHeaders http.Header
	if directName != "" {
		socketHeaders = http.Header{"Origin": []string{baseURL}}
	}
	dialer := websocket.Dialer{HandshakeTimeout: time.Second, Subprotocols: []string{codec.name}, TLSClientConfig: tlsClient, NetDialContext: dialOwned}
	if advertisedPort != 0 {
		bad, response, err := dialer.DialContext(ctx, wsURL, http.Header{"Origin": []string{"https://" + backendAuthority}})
		if bad != nil {
			_ = bad.Close()
		}
		if response != nil {
			_ = response.Body.Close()
		}
		if err == nil || response == nil || response.StatusCode != http.StatusForbidden ||
			response.Header.Get("Cache-Control") != "private, no-store" {
			t.Fatal("named WSS accepted the owned listener's physical Origin as advertised authority")
		}
	}
	conn, _, err := dialer.DialContext(ctx, wsURL, socketHeaders)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	tlsConn, tlsOK := conn.UnderlyingConn().(*tls.Conn)
	if conn.Subprotocol() != codec.name || !tlsOK || tlsConn.ConnectionState().Version != tls.VersionTLS13 {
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
	wireReads.delayNext.Store(true)
	subscribe(5, next, false)
	if !wireReads.lateObserved.Load() || reads.Load() != 3 || wireReads.point.Load() != 1 ||
		wireReads.sealed.Load() != 2 || policyCalls.Load() != 1 || wireReads.invalidRequest.Load() {
		t.Fatal("late real response was not denied exactly once without discovery fallback")
	}
	subscribe(6, recovered, true)
	retiring, _, err := dialer.DialContext(ctx, wsURL, socketHeaders)
	if err != nil {
		t.Fatal("dial the protected connection to revoke")
	}
	defer retiring.Close()
	if retiring.SetReadDeadline(time.Now().Add(2*time.Second)) != nil || retiring.SetWriteDeadline(time.Now().Add(2*time.Second)) != nil {
		t.Fatal("bound retiring connection operations")
	}
	sendRetiring := func(cmd *protocol.Command) {
		t.Helper()
		body, err := codec.encoder.Encode(cmd)
		if err != nil || retiring.WriteMessage(codec.kind, body) != nil {
			t.Fatal("send retiring protected command")
		}
	}
	sendRetiring(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: issued.Token}})
	kind, frame, err := retiring.ReadMessage()
	if err != nil || kind != codec.kind {
		t.Fatal("retiring connection did not receive native CONNECT")
	}
	connected, err := codec.decoder(frame).Decode()
	if err != nil || connected == nil || connected.Id != 1 || connected.Connect == nil || connected.Error != nil {
		t.Fatal("retiring connection was not admitted before revocation")
	}
	route, err := adapter.WorldTopic(next)
	if err != nil {
		t.Fatal("encode retiring same-world route")
	}
	rotateOnRead.Store(true)
	sendRetiring(&protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: route}})
	for {
		kind, frame, err := retiring.ReadMessage()
		if err != nil {
			var closeErr *websocket.CloseError
			if !errors.As(err, &closeErr) || closeErr.Code != int(upstream.DisconnectInvalidToken.Code) {
				t.Fatal("authoritatively stale connection did not receive terminal invalid-token close")
			}
			break
		}
		if kind != codec.kind {
			t.Fatal("unexpected retiring connection frame")
		}
		dec := codec.decoder(frame)
		for {
			reply, err := dec.Decode()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil || reply == nil || reply.Push == nil || reply.Push.Disconnect == nil ||
				reply.Push.Disconnect.Code != upstream.DisconnectInvalidToken.Code {
				t.Fatal("authoritatively stale connection stayed open or returned a nonterminal reply")
			}
		}
	}
	if !cutover.Load() || reads.Load() != 6 || wireReads.point.Load() != 2 || wireReads.sealed.Load() != 4 ||
		policyCalls.Load() != 2 || wireReads.invalidRequest.Load() {
		t.Fatal("fresh same-world subscription did not withdraw the observed stale connection")
	}
	// The other same-actor socket remains open; scope denials cannot start revalidation.
	// 另一个同主体连接保持开启；作用域拒绝不会触发重新校验。
	subscribe(9, foreignAlias, false)
	if reads.Load() != 6 {
		t.Fatal("denied scope reached authority after revocation")
	}
	pub, _ := adapter.WorldTopic(public)
	result := exchange(&protocol.Command{Id: 7, Publish: &protocol.PublishRequest{Channel: pub, Data: []byte(`{"marker":"disabled"}`)}})
	if result.Error == nil || result.Error.Code != upstream.ErrorPermissionDenied.Code {
		t.Fatal("protected runtime unexpectedly mounted client publication")
	}
	wireReads.withholdWrite.Store(true)
	exchangeHTTP(credential, validBody, http.StatusServiceUnavailable)
	if !wireReads.confirmedWrite.Load() || wireReads.issued.Load() != 2 {
		t.Fatal("withheld response did not exercise already committed storage")
	}
	item := wireReads.protectedWriteBarrier.item
	putKey := map[string]types.AttributeValue{"pk": item["pk"], "sk": item["sk"]}
	verified, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(table), Key: putKey, ConsistentRead: aws.Bool(true)})
	if err != nil || verified == nil || getString(verified.Item, "schema") != issuedSchema {
		t.Fatal("late response did not retain the exact committed owned session row")
	}
	if holdSealed {
		wireReads.holdSealed.Store(true)
		route, err := adapter.WorldTopic(next)
		if err != nil {
			t.Fatal("encode protected shutdown route")
		}
		body, err := codec.encoder.Encode(&protocol.Command{Id: 8, Subscribe: &protocol.SubscribeRequest{Channel: route}})
		if err != nil || conn.WriteMessage(codec.kind, body) != nil {
			t.Fatal("submit protected shutdown revalidation")
		}
		select {
		case <-wireReads.sealedHeld:
		case <-time.After(time.Second):
			t.Fatal("did not hold the official sealed revalidation result")
		}
	}
	wireReads.holdOwnerRead.Store(true)
	go func() {
		select {
		case <-wireReads.ownerRead:
			stopHost()
		case <-ctx.Done():
		}
	}()
	exchangeHTTP(credential, validBody, http.StatusServiceUnavailable)
	select {
	case err := <-wireReads.ownerCanceled:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("provider context did not observe owner cancellation before its deadline")
		}
	default:
		t.Fatal("the protected exchange did not reach the held official provider read")
	}
	if wireReads.issued.Load() != 2 {
		t.Fatal("owner cancellation allowed an issuance write")
	}
	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	_, _, readErr := conn.ReadMessage()
	var timeout net.Error
	if readErr == nil || errors.As(readErr, &timeout) && timeout.Timeout() {
		t.Fatal("upgraded connection did not close during bounded shutdown")
	}
	if expectDrainTimeout {
		if err := host.Wait(); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("held provider did not produce bounded drain error: %v", err)
		}
		select {
		case <-wireReads.sealedExit:
			t.Fatal("timeout was mistaken for confirmed provider exit")
		default:
		}
		releaseSealed()
		select {
		case <-wireReads.sealedExit:
		case <-ctx.Done():
			t.Fatal("official provider did not exit after controlled release")
		}
		return
	}
	if holdSealed {
		raw := conn.UnderlyingConn()
		if err := raw.SetReadDeadline(time.Now().Add(7 * time.Second)); err != nil {
			t.Fatal("set physical transport close deadline")
		}
		var scratch [1]byte
		if n, err := raw.Read(scratch[:]); n != 0 || err == nil || errors.As(err, &timeout) && timeout.Timeout() {
			t.Fatal("upstream WebSocket transport did not close before provider release")
		}
		waited := make(chan error, 1)
		go func() { waited <- host.Wait() }()
		select {
		case <-wireReads.sealedExit:
			t.Fatal("protected revalidation escaped its test owner")
		case err := <-waited:
			t.Fatalf("host Wait returned with sealed revalidation still held after transport close: %v", err)
		// After observed socket closure, exceed pinned Centrifuge's independent
		// five-second subscribe cleanup wait without exceeding the fixture drain.
		// 在确认套接字关闭后，等待超过锁定版本 Centrifuge 独立的五秒订阅清理时限，
		// 但不超过测试夹具的排空时限。
		case <-time.After(6 * time.Second):
		}
		releaseSealed()
		if err := <-waited; err != nil {
			t.Fatal("shared protected runtime did not drain after sealed revalidation release", err)
		}
		if policyCalls.Load() != 2 {
			t.Fatal("late sealed revalidation reached policy after draining")
		}
	} else if err := host.Wait(); err != nil {
		t.Fatal("shared protected runtime did not drain", err)
	}

}

func ownedProtectedTLS(t *testing.T, dnsNames ...string) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "owned local protected fixture"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		BasicConstraintsValid: true, IsCA: true, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, DNSNames: dnsNames}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, pool
}
