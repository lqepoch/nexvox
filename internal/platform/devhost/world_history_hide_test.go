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

func TestActualLocalSettledWorldHistoryHide(t *testing.T) {
	t.Run("default", func(t *testing.T) { testActualLocalSettledWorldHistoryHide(t, false) })
	t.Run("commit", func(t *testing.T) { testActualLocalSettledWorldHistoryHide(t, true) })
}

func testActualLocalSettledWorldHistoryHide(t *testing.T, commit bool) {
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
	doc.AllowWorldHistory, doc.AllowWorldBookmark, doc.AllowWorldHistoryHide = true, true, true
	if commit {
		doc.WorldBookmarkOrder = []byte(`"commit"`)
	}
	doc.WorldHistoryViewer = &worldHistoryViewerJSON{Bearer: fixtureWithAllRoles(t).Bearer, Actor: "reader"}
	file := filepath.Join(t.TempDir(), "owned.json")
	raw, err := json.Marshal(doc)
	if err != nil || os.WriteFile(file, raw, 0600) != nil {
		t.Fatal("write owned authorized fixture")
	}
	origin, stop := liveLocalCommand(t, bin, file)
	defer stop()
	viewer, author := doc.WorldHistoryViewer.Bearer, doc.Bearer
	client := &http.Client{Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()
	ws := tradeDial(t, origin, author)
	defer ws.Close()
	testWS(t, ws, 2, "subscribe", map[string]string{"channel": topic}, true)
	testWS(t, ws, 3, "publish", map[string]string{"channel": topic, "data": "denied"}, false)
	const hidden = "body for later history hide"
	send := func(key, body string) string {
		t.Helper()
		code, got := testPost(t, client, origin, restPath, author, key, body, false, false)
		if code != http.StatusAccepted || got.ID == "" {
			t.Fatal("legacy acceptance missing", code)
		}
		requireTradeFrame(t, ws, topic, got.ID, body)
		return got.ID
	}
	a, b, c := send("hide-a", "older content"), send("hide-b", hidden), send("hide-c", "newer content")
	const hidePath = restPath + "/history-hide"
	const mark = restPath + "/bookmark"
	request := func(method, path, who, payload string) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, origin+path, strings.NewReader(payload))
		if err != nil {
			t.Fatal("construct local hide request")
		}
		req.Header.Set("Authorization", "Bearer "+who)
		if payload != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal("execute local hide request", err)
		}
		defer res.Body.Close()
		bytes, err := io.ReadAll(io.LimitReader(res.Body, 4096))
		if err != nil {
			t.Fatal("read exact bounded response", err)
		}
		return res.StatusCode, strings.TrimSpace(string(bytes))
	}
	check := func(method, path, who, payload string, want int) string {
		t.Helper()
		status, got := request(method, path, who, payload)
		if status != want {
			t.Fatalf("status %d, want %d", status, want)
		}
		if want != http.StatusOK && strings.Contains(got, hidden) {
			t.Fatal("hide failure disclosed body")
		}
		return got
	}
	first := check(http.MethodGet, restPath+"?pageSize=1", viewer, "", http.StatusOK)
	var page localWorldHistoryPage
	if json.Unmarshal([]byte(first), &page) != nil || page.Next == "" || len(page.Messages) != 1 || page.Messages[0].ID != c {
		t.Fatal("no exact prehide continuation")
	}
	check(http.MethodPut, mark, viewer, `{"messageId":"`+b+`"}`, http.StatusOK)
	cmd := `{"messageId":"` + b + `","expectedRevision":0}`
	check(http.MethodPut, hidePath, viewer, cmd, http.StatusUnauthorized)
	check(http.MethodPut, strings.Replace(hidePath, "test-world", "foreign", 1), author, cmd, http.StatusNotFound)
	check(http.MethodPut, hidePath, author, `{"messageId":"unknown","expectedRevision":0}`, http.StatusNotFound)
	check(http.MethodPut, hidePath, author, `{"messageId":"`+b+`"}`, http.StatusBadRequest)

	// Receiving a frame can race ahead of the dispatch owner's acknowledgment.
	// 收到帧可能早于分发所有者确认。
	until := time.Now().Add(3 * time.Second)
	for {
		status, got := request(http.MethodPut, hidePath, author, cmd)
		if status == http.StatusOK {
			if got != `{"revision":1}` {
				t.Fatal("hide response disclosed extra state")
			}
			break
		}
		if status != http.StatusConflict || !time.Now().Before(until) {
			t.Fatalf("hide of settled own message failed: %d", status)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := check(http.MethodPut, hidePath, author, cmd, http.StatusOK); got != `{"revision":1}` {
		t.Fatal("exact hide repeat lost revision")
	}
	check(http.MethodPut, mark, viewer, `{"messageId":"`+b+`"}`, http.StatusNotFound)
	if got := check(http.MethodPut, mark, viewer, `{"messageId":"`+a+`"}`, http.StatusOK); got != `{"bookmark":null}` {
		t.Fatal("hidden existing bookmark rewound or was disclosed")
	}
	if got := check(http.MethodGet, mark+"/summary", viewer, "", http.StatusOK); got != `{"newAcceptedSinceBookmark":1,"hasMore":false}` {
		t.Fatal("summary disagreed with hidden cutoff")
	}
	next := check(http.MethodGet, restPath+"?pageSize=1&pageToken="+url.QueryEscape(page.Next), viewer, "", http.StatusOK)
	page = localWorldHistoryPage{}
	if strings.Contains(next, hidden) || json.Unmarshal([]byte(next), &page) != nil || page.Next != "" || len(page.Messages) != 1 || page.Messages[0].ID != a {
		t.Fatal("preexisting cursor revealed hidden content")
	}
	if code, got := testPost(t, client, origin, restPath, author, "hide-b", hidden, false, false); code != http.StatusAccepted || got.ID != b {
		t.Fatal("hide changed original legacy acceptance")
	}
}
