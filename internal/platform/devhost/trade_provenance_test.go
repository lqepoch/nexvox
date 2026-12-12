//go:build linux || darwin

package devhost

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	sdk "github.com/centrifugal/centrifuge-go"
)

func TestActualTradeProvenanceNegotiation(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "nexvox")
	build, stopBuild := context.WithTimeout(t.Context(), 45*time.Second)
	out, err := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox").CombinedOutput()
	stopBuild()
	if err != nil {
		t.Fatalf("build formal executable: %v\n%s", err, out)
	}
	for _, v2 := range []bool{false, true} {
		name := "legacy"
		if v2 {
			name = "explicit_v2"
		}
		t.Run(name, func(t *testing.T) {
			doc := fixtureWithAllRoles(t)
			doc.Tenant, doc.World, doc.Channel = "test-tenant", "test-world", "test-chat"
			doc.Trade.ProvenanceV2 = v2
			file := filepath.Join(t.TempDir(), "owner.json")
			data, err := json.Marshal(doc)
			if err != nil || os.WriteFile(file, data, 0600) != nil {
				t.Fatal("write protected Trade fixture")
			}
			origin, stop := liveLocalCommand(t, bin, file)
			defer stop()
			defer http.DefaultClient.CloseIdleConnections()
			if status, _, _ := tradePost(t, origin, tradeBase+"/create", doc.Trade.ManagerBearer, `{"expectedRevision":0}`, false); status != http.StatusCreated {
				t.Fatalf("create exact Trade route: %d", status)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			const offer = `{"protocol_version":2}`
			const body = "canonical Trade account publication"
			const otherTopic = "v1:tr:test-tenant:test-world:other"
			var inboxes []<-chan sdk.PublicationEvent
			for _, ctor := range []func(string, sdk.Config) *sdk.Client{sdk.NewJsonClient, sdk.NewProtobufClient} {
				peer := connectFormalSDK(t, ctx, origin, doc.Bearer, ctor)
				defer peer.Close()
				var options sdk.SubscriptionConfig
				confirmation := ""
				if v2 {
					deniedSDKSubscribe(t, ctx, peer, tradeSocketTopic)
					deniedTradeVersionOffer(t, ctx, peer, tradeSocketTopic, `{"protocol_version":1}`)
					deniedTradeVersionOffer(t, ctx, peer, tradeSocketTopic, `{"protocol_version":2,"sender_id":"forged"}`)
					deniedTradeVersionOffer(t, ctx, peer, otherTopic, offer)
					deniedTradeVersionOptions(t, ctx, peer, tradeSocketTopic, sdk.SubscriptionConfig{Data: []byte(offer), Recoverable: true})
					options.Data = []byte(offer)
					confirmation = offer
				} else {
					// Legacy subscribers may already send arbitrary application data.
					// 旧版订阅者可能已经发送任意应用数据。
					options.Data = []byte(`{"legacy":"application data"}`)
				}
				sub, err := peer.NewSubscription(tradeSocketTopic, options)
				if err != nil {
					t.Fatal("create official Trade subscription")
				}
				accepted := make(chan string, 1)
				inbox := make(chan sdk.PublicationEvent, 1)
				sub.OnSubscribed(func(e sdk.SubscribedEvent) { offerSDKResult(accepted, string(e.Data)) })
				sub.OnError(func(sdk.SubscriptionErrorEvent) { offerSDKResult(accepted, "denied") })
				sub.OnPublication(func(e sdk.PublicationEvent) { offerSDKResult(inbox, e) })
				if sub.Subscribe() != nil || awaitSDKResult(t, ctx, accepted, "exact native Trade subscribe reply") != confirmation {
					t.Fatal("wrong native Trade protocol confirmation")
				}
				inboxes = append(inboxes, inbox)
				_, err = peer.Publish(ctx, tradeSocketTopic, []byte(`{}`))
				requireSDKPermissionDenied(t, err)
				if v2 {
					if _, err := sub.History(ctx); err == nil {
						t.Fatal("history unexpectedly enabled for version two")
					}
				}
			}
			if status, _, _ := tradePost(t, origin, tradeBase+"/broadcasts", doc.Bearer, `{"body":"no","sender_id":"forged"}`, false); status != http.StatusBadRequest {
				t.Fatalf("caller-supplied sender accepted: %d", status)
			}
			if status, _, _ := tradePost(t, origin, tradeBase+"/broadcasts", doc.Trade.ManagerBearer, `{"body":"not the player"}`, false); status != http.StatusUnauthorized {
				t.Fatalf("management credential published: %d", status)
			}
			if v2 {
				const alias = "/v1/tenants/test-tenant/worlds/test-world/trade-channels/other/create"
				if status, _, _ := tradePost(t, origin, alias, doc.Trade.ManagerBearer, `{"expectedRevision":0}`, false); status != http.StatusNotFound {
					t.Fatalf("versioned policy escaped exact route: %d", status)
				}
			}
			status, published, _ := tradePost(t, origin, tradeBase+"/broadcasts", doc.Bearer, `{"body":"`+body+`"}`, false)
			if status != http.StatusOK || published.ID == "" || published.Status != "published" {
				t.Fatalf("publish one exact Trade frame: %d", status)
			}
			var first []byte
			for i, inbox := range inboxes {
				event := awaitSDKResult(t, ctx, inbox, "single Trade frame")
				var accepted struct {
					At time.Time `json:"accepted_at"`
				}
				if json.Unmarshal(event.Data, &accepted) != nil || accepted.At.IsZero() {
					t.Fatal("publication lacks canonical timestamp")
				}
				suffix := `"message_id":"` + published.ID + `","body":"` + body + `","accepted_at":"` + accepted.At.UTC().Format(time.RFC3339Nano) + `"}`
				want := "{" + suffix
				if v2 {
					want = `{"protocol_version":2,"message_type":"player_chat","sender_kind":"player","sender_id":"primary-player","tenant_id":"test-tenant","world_id":"test-world","channel_kind":"trade","channel_id":"test-chat",` + suffix
				}
				if string(event.Data) != want || i == 1 && string(first) != string(event.Data) {
					t.Fatal("unexpected wire frame or JSON/Protobuf divergence")
				}
				first = event.Data
			}
			if v2 {
				firstTradeRecoveryOffer(t, origin, doc.Bearer)
			}

		})
	}
}

func deniedTradeVersionOffer(t *testing.T, ctx context.Context, peer *sdk.Client, topic, offer string) {
	t.Helper()
	deniedTradeVersionOptions(t, ctx, peer, topic, sdk.SubscriptionConfig{Data: []byte(offer)})
}

func deniedTradeVersionOptions(t *testing.T, ctx context.Context, peer *sdk.Client, topic string, options sdk.SubscriptionConfig) {
	t.Helper()
	sub, err := peer.NewSubscription(topic, options)
	if err != nil {
		t.Fatal("create denied version offer")
	}
	done, closed := make(chan error, 1), make(chan struct{}, 1)
	sub.OnSubscribed(func(sdk.SubscribedEvent) { offerSDKResult(done, nil) })
	sub.OnError(func(e sdk.SubscriptionErrorEvent) { offerSDKResult(done, e.Error) })
	sub.OnUnsubscribed(func(sdk.UnsubscribedEvent) { offerSDKResult(closed, struct{}{}) })
	if sub.Subscribe() != nil {
		t.Fatal("send denied version offer")
	}
	requireSDKPermissionDenied(t, awaitSDKResult(t, ctx, done, "native Trade version refusal"))
	awaitSDKResult(t, ctx, closed, "terminal Trade version refusal")
	if peer.RemoveSubscription(sub) != nil {
		t.Fatal("remove denied version offer")
	}
}

// First-connect Recover is a distinct native command flag, not the SDK's Recoverable option.
// 首次连接的 Recover 是不同的原生命令标志，不同于 SDK 的 Recoverable 选项。
func firstTradeRecoveryOffer(t *testing.T, origin, bearer string) {
	t.Helper()
	ws := tradeDial(t, origin, bearer)
	defer ws.Close()
	type result struct {
		ID    uint64 `json:"id"`
		Error *struct {
			Code uint32 `json:"code"`
		} `json:"error"`
		Subscribe *struct {
			Data         json.RawMessage   `json:"data"`
			Recoverable  bool              `json:"recoverable"`
			Recovered    bool              `json:"recovered"`
			Publications []json.RawMessage `json:"publications"`
		} `json:"subscribe"`
	}
	send := func(id uint64, withOffer bool) result {
		t.Helper()
		sub := map[string]any{"channel": tradeSocketTopic, "recover": true, "epoch": "stale", "offset": 1}
		if withOffer {
			sub["data"] = json.RawMessage(`{"protocol_version":2}`)
		}
		if ws.SetReadDeadline(time.Now().Add(time.Second)) != nil || ws.SetWriteDeadline(time.Now().Add(time.Second)) != nil ||
			ws.WriteJSON(map[string]any{"id": id, "subscribe": sub}) != nil {
			t.Fatal("write native recovery attempt")
		}
		var reply result
		if ws.ReadJSON(&reply) != nil || reply.ID != id {
			t.Fatal("read exact native recovery reply")
		}
		return reply
	}
	rejected := send(2, false)
	if rejected.Error == nil || rejected.Error.Code != 103 || rejected.Subscribe != nil {
		t.Fatal("native first-connection Recover bypassed the version offer")
	}
	fresh := send(3, true)
	if fresh.Error != nil || fresh.Subscribe == nil || string(fresh.Subscribe.Data) != `{"protocol_version":2}` ||
		fresh.Subscribe.Recovered || fresh.Subscribe.Recoverable || len(fresh.Subscribe.Publications) != 0 {
		t.Fatal("versioned first-connection Recover returned anything other than fresh admission")
	}
}
