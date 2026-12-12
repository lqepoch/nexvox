//go:build linux || darwin

package devhost

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	sdk "github.com/centrifugal/centrifuge-go"
)

func TestOperationBudgetFixtureStrict(t *testing.T) {
	if cfg, err := loadOperationBudget(nil, false); err != nil || cfg != nil {
		t.Fatal("omitted budget changed historical behavior")
	}
	for _, raw := range []string{`null`, `{}`, `[]`, `{"subscribe":null}`,
		`{"subscribe":{"rate":1,"intervalMs":99}}`, `{"subscribe":{"rate":129,"intervalMs":100}}`,
		`{"subscribe":{"rate":1,"intervalMs":9223372036854775807}}`,
		`{"subscribe":{"rate":1.5,"intervalMs":100}}`, `{"global":{"rate":1,"intervalMs":100}}`,
		`{"tradeHistory":{"rate":1,"intervalMs":100}}`} {
		if _, err := loadOperationBudget(jsontext.Value(raw), false); !errors.Is(err, errFixture) {
			t.Fatal("invalid or unmounted operation budget accepted")
		}
	}
}

func TestActualNexVoxRealtimeOperationBudget(t *testing.T) {
	file, player := writeFixture(t, true, true)
	raw, err := os.ReadFile(file)
	var cfg fixtureJSON
	if err != nil || json.Unmarshal(raw, &cfg) != nil {
		t.Fatal("read exact local fixture")
	}
	roles := fixtureWithAllRoles(t)
	cfg.Trade = roles.Trade
	cfg.Trade.History = &tradeHistoryFixtureJSON{MaxMessages: 2, TTLSeconds: 30}
	cfg.OperationBudget = jsontext.Value(`{"subscribe":{"rate":1,"intervalMs":15000},"tradeHistory":{"rate":1,"intervalMs":15000}}`)
	raw, err = json.Marshal(cfg)
	if err != nil || os.WriteFile(file, raw, 0600) != nil {
		t.Fatal("write exact owner-only budget fixture")
	}
	bin := filepath.Join(t.TempDir(), "nexvox")
	build, finish := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox")
	out, err := cmd.CombinedOutput()
	finish()
	if err != nil {
		t.Fatalf("build formal command: %v\n%s", err, out)
	}
	origin, stop := liveLocalCommand(t, bin, file)
	defer stop()
	defer http.DefaultClient.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if p, _, _ := tradePost(t, origin, tradeBase+"/create", cfg.Trade.ManagerBearer, `{"expectedRevision":0}`, false); p != http.StatusCreated {
		t.Fatal("approved native Trade definition not activated")
	}
	const marker = "exact retained Trade canary"
	code, receipt, _ := tradePost(t, origin, tradeBase+"/broadcasts", player, `{"body":"exact retained Trade canary"}`, false)
	if code != http.StatusOK || receipt.ID == "" {
		t.Fatal("approved trusted Trade publication not confirmed")
	}
	for _, flavor := range []struct {
		name string
		new  func(string, sdk.Config) *sdk.Client
	}{{"json", sdk.NewJsonClient}, {"protobuf", sdk.NewProtobufClient}} {
		if !t.Run(flavor.name, func(t *testing.T) {
			peer := connectFormalSDK(t, ctx, origin, player, flavor.new)
			defer peer.Close()
			deniedSDKSubscribe(t, ctx, peer, "v1:tr:foreign:test-world:test-chat")
			world := acceptedSDKSubscribe(t, ctx, peer, topic)
			// Different valid scopes avoid the library's already-subscribed path.
			// 使用不同的合法作用域避免触发上游的已订阅返回路径。
			sub, err := peer.NewSubscription(tradeSocketTopic, sdk.SubscriptionConfig{
				MinResubscribeDelay: time.Minute, MaxResubscribeDelay: time.Minute,
			})
			if err != nil {
				t.Fatal("create second legitimate subscription")
			}
			result := make(chan error, 1)
			sub.OnSubscribed(func(sdk.SubscribedEvent) { offerSDKResult(result, nil) })
			sub.OnError(func(e sdk.SubscriptionErrorEvent) { offerSDKResult(result, e.Error) })
			if sub.Subscribe() != nil {
				t.Fatal("issue second legitimate subscription")
			}
			requireTemporaryNativeBudget(t, awaitSDKResult(t, ctx, result, "temporary subscribe budget reply"))
			if sub.Unsubscribe() != nil {
				t.Fatal("explicit native cleanup was not available")
			}
			deniedSDKSubscribe(t, ctx, peer, "v1:tr:test-tenant:foreign:test-chat")
			requireEmptyHistory := func(result sdk.HistoryResult) {
				t.Helper()
				if len(result.Publications) != 0 || result.Offset != 0 || result.Epoch != "" {
					t.Fatal("negative native history reply returned data or position")
				}
			}
			bad, err := peer.History(ctx, topic, sdk.WithHistoryLimit(1))
			requireSDKPermissionDenied(t, err)
			requireEmptyHistory(bad)
			first, err := peer.History(ctx, tradeSocketTopic, sdk.WithHistoryLimit(1))
			if err != nil || len(first.Publications) != 1 || first.Epoch == "" {
				t.Fatal("separate history budget or independent connection denied first authorized read")
			}
			var got publication
			if json.Unmarshal(first.Publications[0].Data, &got) != nil || got.ID != receipt.ID || got.Body != marker {
				t.Fatal("authorized history did not match the exact existing receipt")
			}
			limited, err := peer.History(ctx, tradeSocketTopic, sdk.WithHistoryLimit(1))
			requireTemporaryNativeBudget(t, err)
			requireEmptyHistory(limited)
			foreign, err := peer.History(ctx, "v1:tr:foreign:test-world:test-chat", sdk.WithHistoryLimit(1))
			requireSDKPermissionDenied(t, err)
			requireEmptyHistory(foreign)
			_, err = peer.Publish(ctx, topic, []byte(`{}`))
			requireSDKPermissionDenied(t, err)
			const live = "World still delivers after temporary limits"
			c, accepted := testPost(t, http.DefaultClient, origin, restPath, player, "operation-budget-"+flavor.name, live, false, false)
			if c != http.StatusAccepted || accepted.ID == "" {
				t.Fatal("native callback budgets affected legacy REST send")
			}
			event := awaitSDKResult(t, ctx, world, "existing socket World delivery")
			if json.Unmarshal(event.Data, &got) != nil || got.ID != accepted.ID || got.Body != live {
				t.Fatal("existing subscription did not remain live after 111")
			}
		}) {
			t.FailNow()
		}
	}
}

func requireTemporaryNativeBudget(t *testing.T, err error) {
	t.Helper()
	var wire *sdk.Error
	if !errors.As(err, &wire) || wire.Code != 111 || !wire.Temporary {
		t.Fatal("expected native temporary 111, not a timeout, disconnect or lost admission")
	}
}
