//go:build linux || darwin

package devhost

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"

	sdk "github.com/centrifugal/centrifuge-go"
)

func TestActualNexVoxLegacyAcceptanceQuota(t *testing.T) {
	t.Run("messages", func(t *testing.T) { testActualNexVoxLegacyAcceptanceQuota(t, false) })
	t.Run("bytes", func(t *testing.T) { testActualNexVoxLegacyAcceptanceQuota(t, true) })
}

func testActualNexVoxLegacyAcceptanceQuota(t *testing.T, bytesBudget bool) {
	t.Helper()
	file, token := writeFixture(t, true, true)
	raw, err := os.ReadFile(file)
	var cfg fixtureJSON
	if err != nil || json.Unmarshal(raw, &cfg) != nil {
		t.Fatal("read local fixture")
	}
	const seconds = 5
	cfg.LegacyQuota = jsontext.Value(`{"maxMessages":1,"windowSeconds":5}`)
	msg, directBody := "owned accepted legacy message", "independent direct World marker"
	if bytesBudget {
		cfg.LegacyQuota = jsontext.Value(`{"maxMessages":32,"windowSeconds":5,"maxAcceptedBytes":18}`)
		cfg.MaxTextBytes = jsontext.Value(`14`)
		msg, directBody = "测试预算", "direct"
	}
	cfg.WorldBroadcast = &worldBroadcastFixtureJSON{Quota: 1}
	cfg.SensitiveTerms = jsontext.Value(`["fixed-denied"]`)
	raw, err = json.Marshal(cfg)
	if err != nil || os.WriteFile(file, raw, 0600) != nil {
		t.Fatal("write owner-only quota fixture")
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
	ctx, cancel := context.WithTimeout(t.Context(), 14*time.Second)
	defer cancel()
	peer := connectFormalSDK(t, ctx, origin, token, sdk.NewJsonClient)
	defer peer.Close()
	inbox := acceptedSDKSubscribe(t, ctx, peer, topic)
	_, err = peer.Publish(ctx, topic, []byte(`{}`))
	requireSDKPermissionDenied(t, err)
	client := &http.Client{Transport: &http.Transport{}, Timeout: 2 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	defer http.DefaultClient.CloseIdleConnections()
	post := func(actor, key, body string, expected int) (string, int) {
		t.Helper()
		raw, err := json.Marshal(map[string]string{"body": body})
		if err != nil {
			t.Fatal("encode legacy request")
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+restPath, bytes.NewReader(raw))
		if err != nil {
			t.Fatal("create owned legacy request")
		}
		req.Header.Set("Authorization", "Bearer "+actor)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal("owned legacy request failed")
		}
		defer resp.Body.Close()
		var got struct {
			ID         string   `json:"messageId"`
			Milestones []string `json:"milestones"`
			Reason     string   `json:"reason"`
			Retry      string   `json:"retry"`
		}
		if resp.StatusCode != expected || json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&got) != nil {
			t.Fatalf("legacy HTTP status %d, want %d", resp.StatusCode, expected)
		}
		if expected == http.StatusAccepted {
			if got.ID == "" || len(got.Milestones) != 1 || got.Milestones[0] != "DELIVERY_MILESTONE_ACCEPTED" {
				t.Fatal("legacy acceptance response changed")
			}
		} else if got.ID != "" || len(got.Milestones) != 0 {
			t.Fatal("rejected legacy request produced acceptance evidence")
		}
		if expected != http.StatusTooManyRequests {
			return got.ID, 0
		}
		wait, err := strconv.Atoi(resp.Header.Get("Retry-After"))
		if err != nil || wait < 1 || wait > seconds || got.Reason != "resource_exhausted" || got.Retry != "retry_with_hint" {
			t.Fatal("legacy 429 omitted its bounded retry contract")
		}
		return got.ID, wait
	}
	check := func(id, body string) {
		t.Helper()
		event := awaitSDKResult(t, ctx, inbox, "exact quota publication")
		var got publication
		if json.Unmarshal(event.Data, &got) != nil || got.ID != id || got.Body != body {
			t.Fatal("legacy stream had unexpected or duplicate delivery before its marker")
		}
	}
	post(token+"-wrong", "denied", msg, http.StatusUnauthorized)
	post(token, "filtered", "fixed-denied", http.StatusForbidden)
	first, _ := post(token, "first", msg, http.StatusAccepted)
	check(first, msg)
	post(token, "fresh", msg, http.StatusTooManyRequests)
	for range 2 {
		replay, _ := post(token, "first", msg, http.StatusAccepted)
		if replay != first {
			t.Fatal("historical replay changed while quota exhausted")
		}
	}
	post(token+"-wrong", "first", msg, http.StatusUnauthorized)
	post(token, "filtered-full", "fixed-denied", http.StatusForbidden)
	post(token, "first", "changed body", http.StatusConflict)
	_, wait := post(token, "fresh", msg, http.StatusTooManyRequests)
	if bytesBudget {
		post(token, "oversized", "测试预算限制", http.StatusForbidden)
		six, _ := post(token, "exact-fit", "正好", http.StatusAccepted)
		check(six, "正好")
	}
	status, live, _ := tradePost(t, origin, worldDirectPath, token, `{"body":"`+directBody+`"}`, false)
	if status != http.StatusOK || live.ID == "" || live.Status != "published" {
		t.Fatal("legacy quota incorrectly fenced direct World")
	}
	check(live.ID, directBody)
	// Wait once using the authoritative hint rather than issuing guesses.
	// 仅按权威提示等待一次，不通过多次请求猜测窗口状态。
	timer := time.NewTimer(time.Duration(wait) * time.Second)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal("quota window exceeded bounded proof time")
	}
	second, _ := post(token, "fresh", msg, http.StatusAccepted)
	if second == first {
		t.Fatal("fresh key was mistaken for exact replay")
	}
	check(second, msg)
}

func TestLegacyAcceptanceQuotaFixtureRejectsExplicitInvalidSelection(t *testing.T) {
	file, _ := writeFixture(t, true, true)
	before, err := loadFixture(file)
	if err != nil || before.legacyAcceptance != nil {
		t.Fatal("omitted quota changed historical fixture behavior")
	}
	raw, err := os.ReadFile(file)
	var cfg fixtureJSON
	if err != nil || json.Unmarshal(raw, &cfg) != nil {
		t.Fatal("read fixture options")
	}
	for _, invalid := range []string{`null`, `{}`, `[]`, `{"maxMessages":1}`,
		`{"maxMessages":0,"windowSeconds":1}`, `{"maxMessages":257,"windowSeconds":1}`,
		`{"maxMessages":1,"windowSeconds":61}`, `{"maxMessages":1,"windowSeconds":1,"actor":"override"}`,
		`{"maxMessages":1,"windowSeconds":1,"maxAcceptedBytes":null}`,
		`{"maxMessages":1,"windowSeconds":1,"maxAcceptedBytes":0}`,
		`{"maxMessages":1,"windowSeconds":1,"maxAcceptedBytes":16383}`,
		`{"maxMessages":1,"windowSeconds":1,"maxAcceptedBytes":4194305}`,
		`{"maxMessages":1,"windowSeconds":1,"maxAcceptedBytes":16384.1}`} {
		cfg.LegacyQuota = jsontext.Value(invalid)
		body, err := json.Marshal(cfg)
		if err != nil || os.WriteFile(file, body, 0600) != nil {
			t.Fatal("write malformed fixture option")
		}
		if _, err := loadFixture(file); err != errFixture {
			t.Fatal("malformed explicit quota selection was silently accepted")
		}
	}
}
