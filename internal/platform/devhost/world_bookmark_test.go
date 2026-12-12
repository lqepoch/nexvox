//go:build linux || darwin

package devhost

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestActualLocalWorldBookmark(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "nexvox")
	build, finish := context.WithTimeout(t.Context(), 45*time.Second)
	out, err := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox").CombinedOutput()
	finish()
	if err != nil {
		t.Fatalf("build actual host: %v\n%s", err, out)
	}
	doc := fixtureWithAllRoles(t)
	doc.Tenant, doc.World, doc.Channel = "test-tenant", "test-world", "test-chat"
	doc.Alliance, doc.Guild, doc.Party, doc.Raid, doc.Map, doc.Proximity = nil, nil, nil, nil, nil, nil
	doc.OwnBlocks, doc.WorldMute, doc.System = nil, nil, nil
	doc.AllowWorldHistory = true
	write := func(name string) string {
		t.Helper()
		b, err := json.Marshal(doc)
		p := filepath.Join(t.TempDir(), name)
		if err != nil || os.WriteFile(p, b, 0600) != nil {
			t.Fatal("write owner-only fixture")
		}
		return p
	}
	disabled := write("disabled.json")
	doc.AllowWorldHistory, doc.AllowWorldBookmark = false, true
	if _, err := loadFixture(write("missing-history.json")); err != errFixture {
		t.Fatal("bookmark enabled without history authority")
	}
	doc.AllowWorldHistory = true
	enabled := write("enabled.json")
	const endpoint = restPath + "/bookmark"
	client := &http.Client{Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()
	request := func(origin, method, path, bearer, payload string, want int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, origin+path, strings.NewReader(payload))
		if err != nil {
			t.Fatal("construct bookmark request")
		}
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		if payload != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set("If-None-Match", `"stale"`)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal("perform bookmark request")
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(res.Body, 2048))
		if err != nil || res.StatusCode != want || want == http.StatusOK && res.Header.Get("Cache-Control") != "private, no-store" {
			t.Fatalf("bookmark status %d, want %d", res.StatusCode, want)
		}
		if strings.Contains(string(raw), "bookmark-message-body") || strings.Contains(string(raw), "nextPageToken") ||
			want != http.StatusOK && strings.Contains(string(raw), `"bookmark":`) {
			t.Fatal("unexpected bookmark disclosure")
		}
		return strings.TrimSpace(string(raw))
	}
	old, stop := liveLocalCommand(t, bin, disabled)
	request(old, http.MethodGet, endpoint, doc.Bearer, "", http.StatusNotFound)
	stop()
	origin, stop := liveLocalCommand(t, bin, enabled)
	defer stop()
	request(origin, http.MethodGet, endpoint, doc.Trade.ManagerBearer, "", http.StatusUnauthorized)
	request(origin, http.MethodGet, strings.Replace(endpoint, "test-world", "other-world", 1), doc.Bearer, "", http.StatusNotFound)
	request(origin, http.MethodGet, endpoint+"?actor=other", doc.Bearer, "", http.StatusBadRequest)
	if raw := request(origin, http.MethodGet, endpoint, doc.Bearer, "", http.StatusOK); raw != `{"bookmark":null}` {
		t.Fatal("initial marker not null")
	}
	status, a := testPost(t, client, origin, restPath, doc.Bearer, "bookmark-one", "bookmark-message-body-a", false, false)
	if status != http.StatusAccepted || a.ID == "" {
		t.Fatal("first acceptance not witnessed")
	}
	status, b := testPost(t, client, origin, restPath, doc.Bearer, "bookmark-two", "bookmark-message-body-b", false, false)
	if status != http.StatusAccepted || b.ID == "" || b.ID == a.ID {
		t.Fatal("second acceptance not witnessed")
	}
	directStatus, direct, _ := tradePost(t, origin, worldDirectPath, doc.Bearer, `{"body":"broker-only"}`, false)
	if directStatus != http.StatusOK || direct.ID == "" || direct.Status != "published" {
		t.Fatal("broker-only witness missing")
	}
	advance := func(id string, want int) string {
		t.Helper()
		return request(origin, http.MethodPut, endpoint, doc.Bearer, fmt.Sprintf(`{"messageId":%q}`, id), want)
	}
	advance(direct.ID, http.StatusNotFound)
	advance("unallocated", http.StatusNotFound)
	advance(a.ID, http.StatusOK)
	latest := advance(b.ID, http.StatusOK)
	var observed struct {
		Bookmark struct {
			ID string    `json:"messageId"`
			At time.Time `json:"acceptedAt"`
		} `json:"bookmark"`
	}
	d := json.NewDecoder(strings.NewReader(latest))
	d.DisallowUnknownFields()
	if d.Decode(&observed) != nil || observed.Bookmark.ID != b.ID || observed.Bookmark.At.IsZero() {
		t.Fatal("bookmark exact accepted identity missing")
	}
	if raw := advance(a.ID, http.StatusOK); raw != latest {
		t.Fatal("stale mark rewound position")
	}
	if raw := request(origin, http.MethodGet, endpoint, doc.Bearer, "", http.StatusOK); raw != latest {
		t.Fatal("read not bound to saved position")
	}
	stop()
	restart, stop2 := liveLocalCommand(t, bin, enabled)
	defer stop2()
	if raw := request(restart, http.MethodGet, endpoint, doc.Bearer, "", http.StatusOK); raw != `{"bookmark":null}` {
		t.Fatal("process restart retained volatile position")
	}
}
