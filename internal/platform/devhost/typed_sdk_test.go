//go:build linux || darwin

package devhost

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	sdk "github.com/centrifugal/centrifuge-go"
)

func TestActualNexVoxTypedSDKProtocols(t *testing.T) {
	file, player := writeFixture(t, true, true)
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal("read local fixture")
	}
	var cfg fixtureJSON
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatal("decode local fixture")
	}
	bearer := func() string {
		t.Helper()
		var seed [32]byte
		if _, err := rand.Read(seed[:]); err != nil {
			t.Fatal("generate fixture credential")
		}
		return syntheticTag + base64.RawURLEncoding.EncodeToString(seed[:])
	}
	manager, backend := bearer(), bearer()
	cfg.Trade = &tradeFixtureJSON{ManagerBearer: manager, ManagerActor: "trade-manager", Quota: 1}
	cfg.Alliance = &allianceFixtureJSON{WriterBearer: backend, ServerID: "verified-backend", WriterEpoch: 2,
		GroupID: "separate-game-alliance", CharacterID: "bound-player-character"}
	configPath := filepath.Join(t.TempDir(), "typed.json")
	value, err := json.Marshal(cfg)
	if err != nil || os.WriteFile(configPath, value, 0600) != nil {
		t.Fatal("write owner-only test fixture")
	}
	bin := filepath.Join(t.TempDir(), "nexvox")
	build, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build formal command: %v\n%s", err, output)
	}
	origin, stop := liveLocalCommand(t, bin, configPath)
	t.Cleanup(http.DefaultClient.CloseIdleConnections)
	ctx, done := context.WithTimeout(t.Context(), 12*time.Second)
	defer done()
	newClient := func(constructor func(string, sdk.Config) *sdk.Client) *sdk.Client {
		return connectFormalSDK(t, ctx, origin, player, constructor)
	}
	jsonPeer, protobufPeer := newClient(sdk.NewJsonClient), newClient(sdk.NewProtobufClient)
	probes := [2]<-chan sdk.PublicationEvent{}
	status, trade, _ := tradePost(t, origin, tradeBase+"/create", manager, `{"expectedRevision":0}`, false)
	if status != http.StatusCreated || trade.Revision != 1 || trade.State != "active" {
		t.Fatal("typed Trade creation not confirmed")
	}
	for i, peer := range []*sdk.Client{jsonPeer, protobufPeer} {
		deniedSDKSubscribe(t, ctx, peer, "v1:tr:foreign:test-world:test-chat")
		probes[i] = acceptedSDKSubscribe(t, ctx, peer, tradeSocketTopic)
		// Fence the subscribe reply before the later server publication.
		// 在之后的服务端发布前，确认订阅之后的命令已处理。
		_, err := peer.Publish(ctx, tradeSocketTopic, []byte(`{}`))
		requireSDKPermissionDenied(t, err)
	}
	const body = "official typed SDK delivery"
	status, trade, _ = tradePost(t, origin, tradeBase+"/broadcasts", player, `{"body":"official typed SDK delivery"}`, false)
	if status != http.StatusOK || trade.Status != "published" || trade.ID == "" {
		t.Fatal("authorized Trade publication not confirmed")
	}
	for i, publications := range probes {
		event := awaitSDKResult(t, ctx, publications, "Trade publication")
		var got struct {
			ID   string `json:"message_id"`
			Body string `json:"body"`
		}
		if err := json.Unmarshal(event.Data, &got); err != nil || got.ID != trade.ID || got.Body != body {
			t.Fatalf("SDK flavor %d did not receive the same Trade receipt and body", i)
		}
	}
	jsonPeer.Close()

	// Only test fresh Alliance admission; publication and recovery stay disabled.
	// 仅测试新的联盟订阅；发布和恢复仍禁用。
	deniedSDKSubscribe(t, ctx, protobufPeer, allianceTopic)
	const add = `{"commandId":"typed-sdk-add","definitionRevision":1,"expectedMembershipRevision":0,"changes":[{"characterId":"bound-player-character","present":true}]}`
	if code, revision := postAlliance(t, origin, alliancePath, backend, add); code != http.StatusOK || revision != 1 {
		t.Fatal("Alliance membership add not confirmed")
	}
	acceptedSDKSubscribe(t, ctx, protobufPeer, allianceTopic)
	const remove = `{"commandId":"typed-sdk-remove","definitionRevision":1,"expectedMembershipRevision":1,"changes":[{"characterId":"bound-player-character","present":false}]}`
	if code, revision := postAlliance(t, origin, alliancePath, backend, remove); code != http.StatusOK || revision != 2 {
		t.Fatal("Alliance membership removal not confirmed")
	}
	protobufPeer.Close()
	freshPeer := newClient(sdk.NewProtobufClient)
	deniedSDKSubscribe(t, ctx, freshPeer, allianceTopic)
	freshPeer.Close()
	http.DefaultClient.CloseIdleConnections()
	stop()
}

func connectFormalSDK(t *testing.T, ctx context.Context, origin, player string, constructor func(string, sdk.Config) *sdk.Client) *sdk.Client {
	t.Helper()
	peer := constructor("ws"+strings.TrimPrefix(origin, "http")+socketPath, sdk.Config{
		Token: player, ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second, HandshakeTimeout: 2 * time.Second,
		Proxy: func(*http.Request) (*url.URL, error) { return nil, nil },
	})
	t.Cleanup(peer.Close)
	connected := make(chan struct{}, 1)
	peer.OnConnected(func(sdk.ConnectedEvent) { offerSDKResult(connected, struct{}{}) })
	if err := peer.Connect(); err != nil {
		t.Fatal("start official SDK connection")
	}
	awaitSDKResult(t, ctx, connected, "connect reply")
	return peer
}

func acceptedSDKSubscribe(t *testing.T, ctx context.Context, peer *sdk.Client, topic string) <-chan sdk.PublicationEvent {
	t.Helper()
	sub, err := peer.NewSubscription(topic)
	if err != nil {
		t.Fatal("create positive SDK subscription")
	}
	accepted := make(chan bool, 1)
	publications := make(chan sdk.PublicationEvent, 1)
	sub.OnSubscribed(func(sdk.SubscribedEvent) { offerSDKResult(accepted, true) })
	sub.OnError(func(sdk.SubscriptionErrorEvent) { offerSDKResult(accepted, false) })
	sub.OnPublication(func(e sdk.PublicationEvent) { offerSDKResult(publications, e) })
	if sub.Subscribe() != nil || !awaitSDKResult(t, ctx, accepted, "positive subscribe reply") {
		t.Fatal("expected positive SDK subscription")
	}
	return publications
}

func deniedSDKSubscribe(t *testing.T, ctx context.Context, peer *sdk.Client, topic string) {
	t.Helper()
	sub, err := peer.NewSubscription(topic)
	if err != nil {
		t.Fatal("create negative SDK subscription")
	}
	const permissionDenied uint32 = 103
	failures := make(chan error, 1)
	ends := make(chan uint32, 1)
	sub.OnSubscribed(func(sdk.SubscribedEvent) { offerSDKResult(failures, nil) })
	sub.OnError(func(e sdk.SubscriptionErrorEvent) { offerSDKResult(failures, e.Error) })
	sub.OnUnsubscribed(func(e sdk.UnsubscribedEvent) { offerSDKResult(ends, e.Code) })
	if sub.Subscribe() != nil {
		t.Fatal("send negative SDK subscribe")
	}
	err = awaitSDKResult(t, ctx, failures, "negative subscribe reply")
	var subscriptionErr sdk.SubscriptionSubscribeError
	if !errors.As(err, &subscriptionErr) {
		t.Fatal("negative SDK subscription did not receive a typed subscribe rejection")
	}
	requireSDKPermissionDenied(t, err)
	if awaitSDKResult(t, ctx, ends, "terminal subscribe denial") != permissionDenied || peer.RemoveSubscription(sub) != nil {
		t.Fatal("negative SDK subscription was not closed with permission denied")
	}
}

func requireSDKPermissionDenied(t *testing.T, err error) {
	t.Helper()
	var protocolErr *sdk.Error
	if !errors.As(err, &protocolErr) || protocolErr.Code != 103 || protocolErr.Temporary {
		t.Fatal("expected official SDK permanent permission-denied reply")
	}
}

func offerSDKResult[T any](result chan<- T, value T) {
	select {
	case result <- value:
	default:
	}
}

func awaitSDKResult[T any](t *testing.T, ctx context.Context, result <-chan T, observation string) T {
	t.Helper()
	select {
	case got := <-result:
		return got
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s", observation)
		var zero T
		return zero
	}
}
