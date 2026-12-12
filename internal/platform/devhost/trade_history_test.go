//go:build linux || darwin

package devhost

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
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

func TestActualNexVoxTradeShortHistory(t *testing.T) {
	file, player := writeFixture(t, true, true)
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal("read the formal test fixture")
	}
	var doc fixtureJSON
	if json.Unmarshal(raw, &doc) != nil {
		t.Fatal("decode the formal test fixture")
	}
	var seed [32]byte
	if _, err := rand.Read(seed[:]); err != nil {
		t.Fatal("generate the independent manager credential")
	}
	manager := syntheticTag + base64.RawURLEncoding.EncodeToString(seed[:])
	doc.Trade = &tradeFixtureJSON{ManagerBearer: manager, ManagerActor: "trade-manager", Quota: 8}
	encode := func(history *tradeHistoryFixtureJSON) string {
		t.Helper()
		clone := *doc.Trade
		clone.History = history
		input := doc
		input.Trade = &clone
		wire, err := json.Marshal(input)
		path := filepath.Join(t.TempDir(), "trade-history.json")
		if err != nil || os.WriteFile(path, wire, 0600) != nil {
			t.Fatal("write the formal owner-only fixture")
		}
		return path
	}
	bin := filepath.Join(t.TempDir(), "nexvox")
	build, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	cmd := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox")
	out, err := cmd.CombinedOutput()
	cancel()
	if err != nil {
		t.Fatalf("build the formal command: %v\n%s", err, out)
	}
	ctx, done := context.WithTimeout(t.Context(), 18*time.Second)
	defer done()
	define := func(origin, action string, revision string, want int) {
		t.Helper()
		p, _, _ := tradePost(t, origin, tradeBase+"/"+action, manager, `{"expectedRevision":`+revision+`}`, false)
		if p != want {
			t.Fatalf("unexpected exact Trade mutation status %d (want %d)", p, want)
		}
	}
	publish := func(origin, marker string) string {
		t.Helper()
		wire, err := json.Marshal(map[string]string{"body": marker})
		if err != nil {
			t.Fatal("encode the publication canary")
		}
		p, receipt, _ := tradePost(t, origin, tradeBase+"/broadcasts", player, string(wire), false)
		if p != http.StatusOK || receipt.Status != "published" || receipt.ID == "" {
			t.Fatalf("actual Trade publication not confirmed: %d", p)
		}
		return receipt.ID
	}
	deny := func(peer *sdk.Client, topic string, options ...sdk.HistoryOption) {
		t.Helper()
		response, err := peer.History(ctx, topic, options...)
		requireSDKPermissionDenied(t, err)
		if len(response.Publications) != 0 || response.Offset != 0 || response.Epoch != "" {
			t.Fatal("concealed denial returned publication or position metadata")
		}
	}
	offOrigin, stopOff := liveLocalCommand(t, bin, encode(nil))
	defer stopOff()
	base := connectFormalSDK(t, ctx, offOrigin, player, sdk.NewJsonClient)
	define(offOrigin, "create", "0", http.StatusCreated)
	publish(offOrigin, "never retained by default")
	disabled, err := base.History(ctx, tradeSocketTopic, sdk.WithHistoryLimit(1))
	var code *sdk.Error
	// The unmounted upstream command is unavailable, not an installed policy denial.
	// 未挂载的上游命令返回不可用，而不是已安装策略的拒绝。
	if !errors.As(err, &code) || code.Code != 108 || code.Temporary ||
		len(disabled.Publications) != 0 || disabled.Offset != 0 || disabled.Epoch != "" {
		t.Fatal("default mode exposes no native History command")
	}
	base.Close()
	http.DefaultClient.CloseIdleConnections()
	stopOff()

	origin, stop := liveLocalCommand(t, bin, encode(&tradeHistoryFixtureJSON{MaxMessages: 2, TTLSeconds: 2}))
	defer stop()
	defer http.DefaultClient.CloseIdleConnections()
	jsonPeer := connectFormalSDK(t, ctx, origin, player, sdk.NewJsonClient)
	pbPeer := connectFormalSDK(t, ctx, origin, player, sdk.NewProtobufClient)
	for _, p := range []*sdk.Client{jsonPeer, pbPeer} {
		deny(p, tradeSocketTopic, sdk.WithHistoryLimit(2))
	}
	define(origin, "create", "0", http.StatusCreated)
	publish(origin, "discarded by count")
	markers := [2]string{"retained marker two", "retained marker three"}
	want := [2]string{publish(origin, markers[0]), publish(origin, markers[1])}
	for _, p := range []*sdk.Client{jsonPeer, pbPeer} {
		result, err := p.History(ctx, tradeSocketTopic, sdk.WithHistoryLimit(2))
		if err != nil || len(result.Publications) != 2 || result.Offset != 3 || result.Epoch == "" {
			t.Fatalf("unexpected owned short history result: n=%d offset=%d err=%v", len(result.Publications), result.Offset, err)
		}
		for i, pub := range result.Publications {
			var m publication
			if json.Unmarshal(pub.Data, &m) != nil || m.ID != want[i] || m.Body != markers[i] || pub.Offset != uint64(i+2) {
				t.Fatalf("retained publication %d did not match the exact receipt and stream offset", i)
			}
		}
		deny(p, topic, sdk.WithHistoryLimit(1))
		deny(p, "v1:tr:foreign:test-world:test-chat", sdk.WithHistoryLimit(1))
		deny(p, tradeSocketTopic, sdk.WithHistoryLimit(3))
		deny(p, tradeSocketTopic, sdk.WithHistoryLimit(1), sdk.WithHistoryReverse(true))
		deny(p, tradeSocketTopic, sdk.WithHistoryLimit(1), sdk.WithHistorySince(&sdk.StreamPosition{Offset: 2, Epoch: result.Epoch}))
	}
	// Cover the bounded memory broker's second-granular expiry without polling.
	// 覆盖有界内存代理按秒到期的行为，不进行轮询。
	wall := time.NewTimer(3 * time.Second)
	defer wall.Stop()
	select {
	case <-wall.C:
	case <-ctx.Done():
		t.Fatal("owned history expiry budget was exhausted")
	}
	for _, p := range []*sdk.Client{jsonPeer, pbPeer} {
		result, err := p.History(ctx, tradeSocketTopic, sdk.WithHistoryLimit(2))
		if err != nil || len(result.Publications) != 0 {
			t.Fatal("short-history records did not expire")
		}
	}
	publish(origin, "secret to archived lookups")
	define(origin, "archive", "1", http.StatusOK)
	for _, p := range []*sdk.Client{jsonPeer, pbPeer} {
		deny(p, tradeSocketTopic, sdk.WithHistoryLimit(2))
		p.Close()
	}
	define(origin, "create", "0", http.StatusConflict)
}
