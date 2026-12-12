//go:build linux || darwin

package devhost

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestActualDedicatedWorldHistoryViewer(t *testing.T) {
	t.Run("default", func(t *testing.T) { testActualDedicatedWorldHistoryViewer(t, false) })
	t.Run("commit", func(t *testing.T) { testActualDedicatedWorldHistoryViewer(t, true) })
}

func testActualDedicatedWorldHistoryViewer(t *testing.T, commit bool) {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "nexvox")
	build, finish := context.WithTimeout(t.Context(), 45*time.Second)
	out, err := exec.CommandContext(build, filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-o", bin, "../../../cmd/nexvox").CombinedOutput()
	finish()
	if err != nil {
		t.Fatalf("build formal host: %v\n%s", err, out)
	}
	doc := fixtureWithAllRoles(t)
	doc.Tenant, doc.World, doc.Channel = "test-tenant", "test-world", "test-chat"
	doc.AllowWorldHistory, doc.AllowWorldBookmark = true, true
	doc.WorldHistoryViewer = &worldHistoryViewerJSON{Bearer: fixtureWithAllRoles(t).Bearer, Actor: "reader-only"}
	viewer := doc.WorldHistoryViewer.Bearer
	if commit {
		doc.WorldBookmarkOrder = []byte(`"commit"`)
	}
	bytes, err := json.Marshal(doc)
	file := filepath.Join(t.TempDir(), "viewer.json")
	if err != nil || os.WriteFile(file, bytes, 0600) != nil {
		t.Fatal("write owned local roles")
	}
	origin, stop := liveLocalCommand(t, bin, file)
	defer stop()
	client := &http.Client{Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()
	const mark = restPath + "/bookmark"
	const summary = mark + "/summary"
	request := func(origin, method, path, token, body string, want int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, origin+path, strings.NewReader(body))
		if err != nil {
			t.Fatal("construct owned viewer request")
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal("execute local viewer request", err)
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(res.Body, 4096))
		if err != nil || res.StatusCode != want {
			t.Fatalf("reader response status %d, want %d", res.StatusCode, want)
		}
		if want != http.StatusOK && (strings.Contains(string(raw), "newAcceptedSinceBookmark") || strings.Contains(string(raw), "viewer-target")) {
			t.Fatal("denial leaked protected state")
		}
		return strings.TrimSpace(string(raw))
	}
	summaryIs := func(origin, want string) {
		t.Helper()
		if got := request(origin, http.MethodGet, summary, viewer, "", http.StatusOK); got != want {
			t.Fatal("accepted-since-bookmark count mismatch")
		}
	}
	const zero = `{"newAcceptedSinceBookmark":0,"hasMore":false}`
	const one = `{"newAcceptedSinceBookmark":1,"hasMore":false}`
	const two = `{"newAcceptedSinceBookmark":2,"hasMore":false}`
	for _, path := range []string{restPath, mark, summary} {
		request(origin, http.MethodGet, path, doc.Bearer, "", http.StatusUnauthorized)
	}
	request(origin, http.MethodGet, strings.Replace(summary, "test-world", "foreign", 1), viewer, "", http.StatusNotFound)
	request(origin, http.MethodGet, summary+"?actor=publisher", viewer, "", http.StatusBadRequest)
	request(origin, http.MethodGet, ownBlocksURL, viewer, "", http.StatusUnauthorized)
	request(origin, http.MethodGet, ownBlocksURL, doc.Bearer, "", http.StatusOK)
	if code, _ := testPost(t, client, origin, restPath, viewer, "viewer-cannot-send", "not admitted", false, false); code != http.StatusUnauthorized {
		t.Fatal("dedicated viewer authorized to send")
	}
	for _, path := range []string{worldDirectPath, tradeBase + "/broadcasts", "/v1/tenants/test-tenant/worlds/test-world/system-channels/test-chat/announcements"} {
		if code, _, _ := tradePost(t, origin, path, viewer, `{"body":"not admitted"}`, false); code != http.StatusUnauthorized {
			t.Fatal("dedicated viewer gained direct publication", code)
		}
	}
	ws, _, err := (&websocket.Dialer{HandshakeTimeout: time.Second}).DialContext(t.Context(), "ws"+strings.TrimPrefix(origin, "http")+socketPath, nil)
	if err != nil {
		t.Fatal("reach owned socket handshake", err)
	}
	testWS(t, ws, 1, "connect", map[string]string{"token": viewer}, false)
	ws.Close()
	mainPeer := tradeDial(t, origin, doc.Bearer)
	testWS(t, mainPeer, 2, "subscribe", map[string]string{"channel": topic}, true)
	mainPeer.Close()
	summaryIs(origin, zero)
	code, older := testPost(t, client, origin, restPath, doc.Bearer, "viewer-first", "viewer-target-a", false, false)
	if code != http.StatusAccepted || older.ID == "" {
		t.Fatal("publisher first acceptance")
	}
	code, newer := testPost(t, client, origin, restPath, doc.Bearer, "viewer-second", "viewer-target-b", false, false)
	if code != http.StatusAccepted || newer.ID == "" || newer.ID == older.ID {
		t.Fatal("publisher second acceptance")
	}
	if code, receipt, _ := tradePost(t, origin, worldDirectPath, doc.Bearer, `{"body":"broker-only not counted"}`, false); code != 200 || receipt.ID == "" {
		t.Fatal("real direct publication comparison missing")
	}
	history := request(origin, http.MethodGet, restPath, viewer, "", http.StatusOK)
	if i, j := strings.Index(history, newer.ID), strings.Index(history, older.ID); i < 0 || j <= i || !strings.Contains(history, "viewer-target-a") {
		t.Fatal("second viewer cannot see publisher's owned history")
	}
	summaryIs(origin, two)
	request(origin, http.MethodPut, mark, viewer, `{"messageId":"`+older.ID+`"}`, http.StatusOK)
	summaryIs(origin, one)
	request(origin, http.MethodPut, mark, viewer, `{"messageId":"`+newer.ID+`"}`, http.StatusOK)
	request(origin, http.MethodPut, mark, viewer, `{"messageId":"`+older.ID+`"}`, http.StatusOK)
	summaryIs(origin, zero)
	stop()
	restart, again := liveLocalCommand(t, bin, file)
	defer again()
	summaryIs(restart, zero)
}
