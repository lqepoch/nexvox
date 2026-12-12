package localchat

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	sdk "github.com/centrifugal/centrifuge-go"
	"github.com/lqepoch/nexvox/internal/app/dispatch"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/observability/logging"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

func TestSDKDeliveryPreservedAcrossDispatchDiagnosticLevels(t *testing.T) {
	for _, level := range []logging.Level{logging.High, logging.Full} {
		t.Run(level.String(), func(t *testing.T) {
			route := channelFor(t, "local")
			cfg := baseConfig(route.Tenant())
			const token = "synthetic-test-credential"
			const body = "loopback body not for diagnostics"
			actor := send.VerifiedActor{Tenant: route.Tenant(), Subject: "local-account"}
			cfg.Verify = func(_ context.Context, value string) (Identity, error) {
				if value != token {
					return Identity{}, errors.New("invalid fixture credential")
				}
				return Identity{Actor: actor, ExpiresAt: time.Now().Add(time.Minute)}, nil
			}
			cfg.Check = func(_ context.Context, who send.VerifiedActor, what channel.WorldChannelKey, action authorization.Action) error {
				if who != actor || what != route || (action != authorization.Publish && action != authorization.Subscribe) {
					return authorization.ErrDenied
				}
				return nil
			}
			ctx, cancel := context.WithTimeout(t.Context(), budget)
			defer cancel()
			var logs bytes.Buffer
			logger, err := logging.New(logging.Config{Level: level}, &logs)
			if err != nil {
				t.Fatal(err)
			}
			pump, err := logging.NewPump(logger, 16)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), budget)
				defer cancel()
				_ = pump.Shutdown(ctx)
			})
			cfg.Diagnostics = pump
			chat, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			client, address := serveLoopback(t, chat)
			topic, err := centrifuge.WorldTopic(route)
			if err != nil {
				t.Fatal(err)
			}
			consumer := sdk.NewJsonClient("ws://"+address+webSocketPath, sdk.Config{
				Token: token, HandshakeTimeout: time.Second, MinReconnectDelay: time.Minute, MaxReconnectDelay: time.Minute,
				Proxy: func(*http.Request) (*url.URL, error) { return nil, nil },
				NetDialContext: func(ctx context.Context, network, target string) (net.Conn, error) {
					if target != address {
						return nil, errors.New("only the owned listener is allowed")
					}
					return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, network, target)
				},
			})
			defer consumer.Close()
			sub, err := consumer.NewSubscription(topic)
			if err != nil {
				t.Fatal(err)
			}
			const warmup = `{"probe":"subscribed"}`
			ready, witnessed := make(chan struct{}), make(chan struct{})
			var subscribed, warmed sync.Once
			payloads := make(chan []byte, 1)
			sub.OnSubscribed(func(sdk.SubscribedEvent) { subscribed.Do(func() { close(ready) }) })
			sub.OnPublication(func(e sdk.PublicationEvent) {
				if string(e.Data) == warmup {
					warmed.Do(func() { close(witnessed) })
					return
				}
				select {
				case payloads <- bytes.Clone(e.Data):
				default:
				}
			})
			if err := sub.Subscribe(); err != nil {
				t.Fatal(err)
			}
			if err := consumer.Connect(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-ready:
			case <-ctx.Done():
				t.Fatal("SDK subscribe timed out")
			}
			// Witness the actual route before dispatch; the subscribe callback alone is not a live-delivery fence.
			// 调度前在实际路由见证预热；订阅回调本身不能保证已可收到实时投递。
			tick := time.NewTicker(25 * time.Millisecond)
			defer tick.Stop()
		warm:
			for {
				if err := chat.realtime.Publish(ctx, route, []byte(warmup)); err != nil {
					t.Fatal(err)
				}
				select {
				case <-witnessed:
					break warm
				case <-tick.C:
				case <-ctx.Done():
					t.Fatal("SDK warmup not witnessed")
				}
			}
			status, receipt := post(t, client, address, route, token, "fixture-idempotency", body)
			if status != http.StatusAccepted || receipt.MessageID == "" || !slices.Equal(receipt.Milestones, []string{"DELIVERY_MILESTONE_ACCEPTED"}) {
				t.Fatalf("unexpected REST receipt: %d %+v", status, receipt)
			}
			stats, err := chat.DispatchOnce(ctx)
			if err != nil || stats != (dispatch.Stats{Claimed: 1, Acknowledged: 1}) {
				t.Fatalf("dispatch: %+v %v", stats, err)
			}
			select {
			case raw := <-payloads:
				var observed struct {
					ID   string `json:"message_id"`
					Body string `json:"body"`
				}
				if err := json.Unmarshal(raw, &observed); err != nil || observed.ID != receipt.MessageID || observed.Body != body {
					t.Fatalf("unexpected SDK publication: %+v %v", observed, err)
				}
			case <-ctx.Done():
				t.Fatal("SDK did not receive the accepted body")
			}
			if err := pump.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			if evidence := pump.Stats(); evidence.Overflow != 0 || evidence.ShutdownDrops != 0 || evidence.SinkFailures != 0 || evidence.Invalid != 0 {
				t.Fatalf("diagnostics dropped: %+v", pump.Stats())
			}
			claims, admissions := 0, 0
			for line := range strings.Lines(logs.String()) {
				var record struct{ Event, Component string }
				if err := json.Unmarshal([]byte(line), &record); err != nil {
					t.Fatal(err)
				}
				switch record.Event {
				case "dispatch_claim_observed":
					claims++
				case "work_completed":
					if record.Component == "realtime" {
						admissions++
					}
				case "dispatch_retry_disposition_recorded", "message_delivered", "delivered":
					t.Fatalf("unwitnessed diagnostic event: %s", record.Event)
				}
			}
			want := 0
			if level == logging.Full {
				want = 1
			}
			if claims != want || admissions != 2 || strings.Contains(logs.String(), body) || strings.Contains(logs.String(), token) || strings.Contains(logs.String(), receipt.MessageID) {
				t.Fatalf("private data or wrong claim/admission count at %s: claims %d want %d, realtime admissions %d want 2", level, claims, want, admissions)
			}
		})
	}
}
