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
	doc.AllowWorldHistory, doc.AllowWorldBookmark, doc.AllowWorldHistoryHide, doc.AllowWorldHistoryEdit = true, true, true, true
	doc.SensitiveTerms = []byte(`["denied-edit"]`)
	doc.MaxTextBytes = []byte(`48`)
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
		if strings.Contains(path, "/history-edit") && res.Header.Get("Cache-Control") != "private, no-store" {
			t.Fatal("edit projection omitted no-store")
		}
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
	const editPath = restPath + "/history-edit"
	editQuery := editPath + "?messageId=" + url.QueryEscape(b)
	editCmd := func(rev int, body string) string {
		raw, err := json.Marshal(map[string]any{"messageId": b, "expectedRevision": rev, "body": body})
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	check(http.MethodGet, editQuery, author, "", http.StatusUnauthorized)
	check(http.MethodPut, editPath, viewer, editCmd(0, "independent"), http.StatusUnauthorized)
	check(http.MethodPut, strings.Replace(editPath, "test-world", "foreign", 1), author, editCmd(0, "independent"), http.StatusNotFound)
	check(http.MethodGet, editQuery+"&messageId="+b, viewer, "", http.StatusBadRequest)
	check(http.MethodGet, editPath+"?messageId=unknown", viewer, "", http.StatusNotFound)
	settle := time.Now().Add(3 * time.Second)
	for {
		status, raw := request(http.MethodGet, editQuery, viewer, "")
		if status == http.StatusOK {
			if raw != `{"revision":0,"body":null}` {
				t.Fatal("untouched edit leaked original")
			}
			break
		}
		if status != http.StatusNotFound || !time.Now().Before(settle) {
			t.Fatalf("untouched settled lookup status %d", status)
		}
		time.Sleep(10 * time.Millisecond)
	}
	check(http.MethodPut, editPath, author, editCmd(0, "denied-edit"), http.StatusForbidden)
	check(http.MethodPut, editPath, author, editCmd(0, strings.Repeat("界", 17)), http.StatusForbidden)
	for range 2 {
		if raw := check(http.MethodPut, editPath, author, editCmd(0, "first correction"), http.StatusOK); raw != `{"revision":1}` {
			t.Fatal("correction receipt changed")
		}
	}
	check(http.MethodPut, editPath, author, editCmd(0, "changed retry"), http.StatusConflict)
	if raw := check(http.MethodPut, editPath, author, editCmd(1, "second correction"), http.StatusOK); raw != `{"revision":2}` {
		t.Fatal("second revision not committed")
	}
	check(http.MethodPut, editPath, author, editCmd(0, "first correction"), http.StatusConflict)
	if raw := check(http.MethodGet, editQuery, viewer, "", http.StatusOK); raw != `{"revision":2,"body":"second correction"}` {
		t.Fatal("reader's current revision missing")
	}
	operator := doc.WorldMute.OperatorBearer
	mute := `{"targetId":"` + doc.Actor + `","durationSeconds":45,"expectedRevision":0}`
	if status, _ := privacyRequest(t, origin, http.MethodPost, exactWorldMutePath, operator, "edit-mute", mute); status != http.StatusOK {
		t.Fatalf("test mute failed: %d", status)
	}
	check(http.MethodPut, editPath, author, editCmd(2, "blocked by mute"), http.StatusForbidden)
	if raw := check(http.MethodGet, editQuery, viewer, "", http.StatusOK); raw != `{"revision":2,"body":"second correction"}` {
		t.Fatal("mute changed reader permission or caused a write")
	}
	unmute := `{"targetId":"` + doc.Actor + `","expectedRevision":1}`
	unmutePath := strings.TrimSuffix(exactWorldMutePath, "mute") + "unmute"
	if status, _ := privacyRequest(t, origin, http.MethodPost, unmutePath, operator, "edit-unmute", unmute); status != http.StatusOK {
		t.Fatalf("test unmute failed: %d", status)
	}
	first := check(http.MethodGet, restPath+"?pageSize=1", viewer, "", http.StatusOK)
	var page localWorldHistoryPage
	if json.Unmarshal([]byte(first), &page) != nil || page.Next == "" || len(page.Messages) != 1 || page.Messages[0].ID != c {
		t.Fatal("no exact prehide continuation")
	}
	full := check(http.MethodGet, restPath, viewer, "", http.StatusOK)
	var all localWorldHistoryPage
	if json.Unmarshal([]byte(full), &all) != nil || len(all.Messages) != 3 ||
		all.Messages[0].ID != c || all.Messages[1].ID != b || all.Messages[2].ID != a ||
		!all.Messages[2].At.Before(all.Messages[1].At) || !all.Messages[1].At.Before(all.Messages[0].At) {
		t.Fatal("unexpected default ordering before window")
	}
	at := func(i int) string { return url.QueryEscape(all.Messages[i].At.UTC().Format(time.RFC3339Nano)) }
	window := restPath + "?pageSize=1&from=" + at(1) + "&through=" + at(0)
	var firstWindow localWorldHistoryPage
	if raw := check(http.MethodGet, window, viewer, "", http.StatusOK); json.Unmarshal([]byte(raw), &firstWindow) != nil ||
		len(firstWindow.Messages) != 1 || firstWindow.Messages[0].ID != c || firstWindow.Messages[0].Body != "newer content" || firstWindow.Next == "" {
		t.Fatal("filtered first page did not include exact upper cutoff")
	}
	windowCursor := "&pageToken=" + url.QueryEscape(firstWindow.Next)
	var secondWindow localWorldHistoryPage
	if raw := check(http.MethodGet, window+windowCursor, viewer, "", http.StatusOK); json.Unmarshal([]byte(raw), &secondWindow) != nil ||
		len(secondWindow.Messages) != 1 || secondWindow.Messages[0].ID != b || secondWindow.Messages[0].Body != hidden || secondWindow.Next != "" {
		t.Fatal("filtered second page did not include exact lower cutoff or leaked older row")
	}
	check(http.MethodGet, window+windowCursor, author, "", http.StatusUnauthorized)
	check(http.MethodGet, strings.Replace(window, "test-world", "foreign", 1)+windowCursor, viewer, "", http.StatusNotFound)
	for _, changed := range []string{
		restPath + "?pageSize=1&from=" + at(2) + "&through=" + at(0),
		restPath + "?pageSize=1&from=" + at(1) + "&through=" + at(1),
		restPath + "?pageSize=1&from=" + at(1),
		restPath + "?pageSize=1",
		restPath + "?pageSize=1&from=" + at(0) + "&through=" + at(1),
	} {
		check(http.MethodGet, changed+windowCursor, viewer, "", http.StatusBadRequest)
	}
	for _, malformed := range []string{"from=", "from=" + at(1) + "&from=" + at(0), "through=2026-01-01T01:00:00%2B01:00"} {
		check(http.MethodGet, restPath+"?"+malformed, viewer, "", http.StatusBadRequest)
	}
	if raw := check(http.MethodGet, restPath+"?from=9999-12-31T23:59:59Z", viewer, "", http.StatusOK); raw != `{"messages":[]}` {
		t.Fatal("future-only window was not empty")
	}
	if raw := check(http.MethodGet, restPath+"?through=9999-12-31T23:59:59Z", viewer, "", http.StatusOK); raw != full {
		t.Fatal("future upper bound did not preserve current accepted rows")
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
	check(http.MethodGet, editQuery, viewer, "", http.StatusNotFound)
	check(http.MethodPut, editPath, author, editCmd(1, "second correction"), http.StatusNotFound)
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
	if raw := check(http.MethodGet, window+windowCursor, viewer, "", http.StatusOK); raw != `{"messages":[]}` {
		t.Fatal("filtered pre-hide cursor leaked the hidden row or escaped its original window")
	}
	if code, got := testPost(t, client, origin, restPath, author, "hide-b", hidden, false, false); code != http.StatusAccepted || got.ID != b {
		t.Fatal("hide changed original legacy acceptance")
	}
}
