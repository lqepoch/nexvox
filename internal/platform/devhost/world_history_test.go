//go:build linux || darwin

package devhost

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

type localWorldHistoryPage struct {
	Messages []struct {
		ID   string    `json:"messageId"`
		Body string    `json:"body"`
		At   time.Time `json:"acceptedAt"`
	} `json:"messages"`
	Next string `json:"nextPageToken"`
}

func TestActualLocalWorldAcceptanceHistory(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "nexvox")
	build, done := context.WithTimeout(t.Context(), 45*time.Second)
	out, err := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox").CombinedOutput()
	done()
	if err != nil {
		t.Fatalf("build formal executable: %v\n%s", err, out)
	}
	base, player := writeFixture(t, true, true)
	disabled, stop := liveLocalCommand(t, bin, base)
	client := &http.Client{Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()
	read := func(origin, path, token string, want int) localWorldHistoryPage {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, origin+path, nil)
		if err != nil {
			t.Fatal("construct exact history query")
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		req.Header.Set("If-None-Match", `"stale"`)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal("read owned formal history")
		}
		defer res.Body.Close()
		if res.StatusCode != want {
			t.Fatalf("history status %d, want %d", res.StatusCode, want)
		}
		raw, err := io.ReadAll(io.LimitReader(res.Body, 16*1024))
		if err != nil {
			t.Fatal("bounded history response unavailable")
		}
		if want != http.StatusMethodNotAllowed && res.Header.Get("Cache-Control") != "private, no-store" {
			t.Fatal("missing history cache policy")
		}
		var page localWorldHistoryPage
		if want == http.StatusOK {
			d := json.NewDecoder(strings.NewReader(string(raw)))
			d.DisallowUnknownFields()
			if d.Decode(&page) != nil {
				t.Fatal("noncanonical history response")
			}
		} else if strings.Contains(string(raw), "nextPageToken") || strings.Contains(string(raw), "acceptedAt") || strings.Contains(string(raw), "history-newer") {
			t.Fatal("denial exposed history")
		}
		return page
	}
	read(disabled, restPath, player, http.StatusMethodNotAllowed)
	stop()

	doc := fixtureWithAllRoles(t)
	doc.Tenant, doc.World, doc.Channel = "test-tenant", "test-world", "test-chat"
	// Use only the exercised features and prove subscribe does not grant history or vice versa.
	// 仅使用本测试中的功能，证明订阅和历史权限不会互相授予。
	doc.Alliance, doc.Guild, doc.Party, doc.Raid, doc.Map, doc.Proximity = nil, nil, nil, nil, nil, nil
	doc.OwnBlocks, doc.WorldMute, doc.System = nil, nil, nil
	doc.AllowWorldHistory = true
	doc.AllowSubscribe = false
	data, err := json.Marshal(doc)
	file := filepath.Join(t.TempDir(), "history.json")
	if err != nil || os.WriteFile(file, data, 0600) != nil {
		t.Fatal("write owner-only history configuration")
	}
	origin, stop := liveLocalCommand(t, bin, file)
	defer stop()
	read(origin, restPath, "", http.StatusUnauthorized)
	read(origin, restPath, doc.Trade.ManagerBearer, http.StatusUnauthorized)
	read(origin, strings.Replace(restPath, "test-world", "foreign", 1)+"?unknown=1", doc.Bearer, http.StatusNotFound)
	read(origin, strings.Replace(restPath, "test-tenant", "foreign", 1), doc.Bearer, http.StatusNotFound)
	read(origin, strings.Replace(restPath, "test-chat", "foreign", 1), doc.Bearer, http.StatusNotFound)
	read(origin, restPath+"?pageSize=1&pageSize=2", doc.Bearer, http.StatusBadRequest)
	read(origin, restPath+"?pageSize=33", doc.Bearer, http.StatusBadRequest)
	if empty := read(origin, restPath, doc.Bearer, http.StatusOK); len(empty.Messages) != 0 || empty.Next != "" {
		t.Fatal("store not initially empty")
	}
	ws := tradeDial(t, origin, doc.Bearer)
	testWS(t, ws, 2, "subscribe", map[string]string{"channel": topic}, false)
	ws.Close()
	code, older := testPost(t, client, origin, restPath, doc.Bearer, "history-a", "history-older", false, false)
	if code != http.StatusAccepted || older.ID == "" {
		t.Fatal("first legacy acceptance missing")
	}
	code, newer := testPost(t, client, origin, restPath, doc.Bearer, "history-b", "history-newer", false, false)
	if code != http.StatusAccepted || newer.ID == "" || newer.ID == older.ID {
		t.Fatal("second legacy acceptance missing")
	}
	if status, direct, _ := tradePost(t, origin, worldDirectPath, doc.Bearer, `{"body":"broker-only direct publication"}`, false); status != http.StatusOK || direct.ID == "" || direct.Status != "published" {
		t.Fatalf("broker-only comparison publication: %d", status)
	}
	first := read(origin, restPath+"?pageSize=1", doc.Bearer, http.StatusOK)
	if len(first.Messages) != 1 || first.Messages[0].ID != newer.ID || first.Messages[0].Body != "history-newer" || first.Messages[0].At.IsZero() || first.Next == "" {
		t.Fatal("wrong first acceptance page")
	}
	path := restPath + "?pageSize=1&pageToken=" + url.QueryEscape(first.Next)
	read(origin, path, doc.Trade.ManagerBearer, http.StatusUnauthorized)
	read(origin, strings.Replace(path, "test-world", "foreign", 1), doc.Bearer, http.StatusNotFound)
	read(origin, restPath+"?pageSize=1&pageToken=bogus", doc.Bearer, http.StatusBadRequest)
	last := read(origin, path, doc.Bearer, http.StatusOK)
	if len(last.Messages) != 1 || last.Messages[0].ID != older.ID || last.Messages[0].Body != "history-older" || !last.Messages[0].At.Before(first.Messages[0].At) || last.Next != "" {
		t.Fatal("wrong final acceptance page or broker-only publication retained")
	}
}
