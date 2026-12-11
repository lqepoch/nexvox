package valkey

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/centrifugal/centrifuge"
	"github.com/gorilla/websocket"
)

const channelsTopic = "world:fixture:local:updates"

func TestLocalValkeyTwoNodes(t *testing.T) {
	executable := os.Getenv("NEXVOX_VALKEY_SERVER")
	if executable == "" {
		t.Skip("set NEXVOX_VALKEY_SERVER to an official local valkey-server for real-process integration")
	}
	executable, err := filepath.Abs(executable)
	if err != nil {
		t.Fatal(err)
	}
	address, auth, stop := startSyntheticValkey(t, executable)
	cfg := Config{
		Mode: Standalone, Namespace: "nexvox-loopback", Endpoints: []string{address},
		AllowInsecureLoopback: true, ConnectTimeout: 500 * time.Millisecond, IOTimeout: 500 * time.Millisecond,
		AuthCredentials: auth,
	}

	a := startNode(t, cfg)
	b := startNode(t, cfg)
	if _, err := a.Publish(channelsTopic, []byte(`{"number":0}`), centrifuge.WithHistory(2, time.Minute)); err != nil {
		t.Fatal(err)
	}
	peer, connected := subscribeThroughWebSocket(t, b, nil)
	initial, ok := connected.Connect.Subs[channelsTopic]
	if !ok || !initial.Recoverable || initial.WasRecovering || initial.Epoch == "" || len(initial.Publications) != 0 {
		t.Fatalf("initial live subscription did not provide a retained-stream cursor: %+v", initial)
	}
	stats, err := a.PresenceStats(channelsTopic)
	if err != nil || stats.NumClients != 1 || stats.NumUsers != 1 {
		t.Fatalf("cross-node presence: %+v; %v", stats, err)
	}

	var firstSeen, lastSeen uint64
	for i := 1; i <= 3; i++ {
		payload := fmt.Appendf(nil, `{"number":%d}`, i)
		if _, err := a.Publish(channelsTopic, payload, centrifuge.WithHistory(2, time.Minute)); err != nil {
			t.Fatal(err)
		}
		push := readBrokerRelay(t, peer)
		if push.Push == nil || push.Push.Channel != channelsTopic || string(push.Push.Pub.Data) != string(payload) ||
			push.Push.Pub.Offset != initial.Offset+uint64(i) {
			t.Fatalf("wrong cross-node delivery or offset: %+v, expected %s", push.Push, payload)
		}
		lastSeen = push.Push.Pub.Offset
		if i == 1 {
			firstSeen = lastSeen
		}
	}

	history, err := b.History(channelsTopic, centrifuge.WithHistoryFilter(centrifuge.HistoryFilter{Limit: -1}))
	if err != nil || len(history.Publications) != 2 {
		t.Fatalf("bounded cross-node history: %+v; %v", history, err)
	}
	if string(history.Publications[0].Data) != `{"number":2}` ||
		string(history.Publications[1].Data) != `{"number":3}` ||
		history.Publications[0].Offset+1 != history.Publications[1].Offset || history.Epoch != initial.Epoch || history.Offset != lastSeen {
		t.Fatalf("history payloads or stream position not preserved: %+v", history)
	}

	if err := peer.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Publish(channelsTopic, []byte(`{"number":4}`), centrifuge.WithHistory(2, time.Minute)); err != nil {
		t.Fatal(err)
	}
	// Move the client from B to A using exactly what the old client saw, not a
	// fresh broker-history position. The broker process and stream are unchanged.
	// 客户端携带旧连接实收游标从 B 切换到 A，不用重新查询的中间件位置；中间件进程与流保持不变。
	handed, recovered := subscribeThroughWebSocket(t, a, map[string]any{"recover": true, "epoch": initial.Epoch, "offset": lastSeen})
	sub := recovered.Connect.Subs[channelsTopic]
	// A recovered result echoes the input offset; replayed publications carry
	// the next offsets. Live delivery must then continue after the replay.
	// 恢复结果回传传入的偏移；后续偏移由重放条目给出，实时投递须接在重放之后。
	if !sub.WasRecovering || !sub.Recovered || len(sub.Publications) != 1 || string(sub.Publications[0].Data) != `{"number":4}` ||
		sub.Publications[0].Offset != lastSeen+1 || sub.Offset != lastSeen || sub.Epoch != initial.Epoch {
		t.Fatalf("wrong retained replay after handoff: %+v", sub)
	}
	if _, err := b.Publish(channelsTopic, []byte(`{"number":5}`), centrifuge.WithHistory(2, time.Minute)); err != nil {
		t.Fatal(err)
	}
	live := readBrokerRelay(t, handed)
	if live.Push == nil || live.Push.Channel != channelsTopic || string(live.Push.Pub.Data) != `{"number":5}` ||
		live.Push.Pub.Offset != lastSeen+2 {
		t.Fatalf("wrong live continuation after handoff: %+v", live)
	}
	if err := handed.Close(); err != nil {
		t.Fatal(err)
	}

	// With only the last two rows retained, the older cursor crosses a gap.
	// 同一流只保留末两条，早期游标跨越断档，不能声称完整恢复。
	gappedPeer, missed := subscribeThroughWebSocket(t, b, map[string]any{"recover": true, "epoch": initial.Epoch, "offset": firstSeen})
	gap := missed.Connect.Subs[channelsTopic]
	if !gap.Recoverable || !gap.WasRecovering || gap.Recovered || len(gap.Publications) != 0 || gap.Epoch != initial.Epoch ||
		gap.Offset != lastSeen+2 {
		t.Fatalf("gapped cursor was not explicitly unrecovered: %+v", gap)
	}
	// The first push after the failed replay must be the next live event, not
	// any delayed publication from the retained prefix.
	// 恢复失败后的首条推送必须是下一条实时消息，而不是延迟的保留历史消息。
	if _, err := a.Publish(channelsTopic, []byte(`{"number":6}`), centrifuge.WithHistory(2, time.Minute)); err != nil {
		t.Fatal(err)
	}
	firstAfterGap := readBrokerRelay(t, gappedPeer)
	if firstAfterGap.Push == nil || firstAfterGap.Push.Channel != channelsTopic ||
		firstAfterGap.Push.Pub.Offset != gap.Offset+1 || string(firstAfterGap.Push.Pub.Data) != `{"number":6}` {
		t.Fatalf("wrong first live continuation after explicit replay gap: %+v", firstAfterGap)
	}

	stop()
	if _, err := a.Publish(channelsTopic, []byte(`{"outage":true}`)); err == nil {
		t.Fatal("publish returned success during broker outage")
	}
	if _, err := b.History(channelsTopic); err == nil {
		t.Fatal("history returned success during broker outage")
	}
	t.Log("actual Valkey: two-node WebSocket fanout, cross-node presence, bounded history, retained-cursor node handoff and live continuation, explicit retention-gap refusal, and fail-closed local outage")
}

func startSyntheticValkey(t *testing.T, binary string) (string, func(centrifuge.RedisAuthCredentialsContext) (centrifuge.RedisAuthCredentials, error), func()) {
	t.Helper()
	reserved, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reserved.Addr().String()
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		reserved.Close()
		t.Fatal(err)
	}
	var random [24]byte
	rand.Read(random[:])
	password := hex.EncodeToString(random[:])
	cmd := exec.Command(binary, "--bind", "127.0.0.1", "--port", port,
		"--protected-mode", "yes", "--daemonize", "no", "--appendonly", "no", "--save", "",
		"--requirepass", password, "--dir", t.TempDir())
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	if err := reserved.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exited)
	}()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			_ = cmd.Process.Kill()
			select {
			case <-exited:
			case <-time.After(time.Second):
				t.Error("Valkey process did not stop in time")
			}
		})
	}
	t.Cleanup(stop)

	deadline := time.NewTimer(4 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		if authenticatedPing(address, password) {
			return address, func(centrifuge.RedisAuthCredentialsContext) (centrifuge.RedisAuthCredentials, error) {
				return centrifuge.RedisAuthCredentials{Username: "default", Password: password}, nil
			}, stop
		}
		select {
		case <-exited:
			t.Fatal("local Valkey process exited before readiness")
		case <-deadline.C:
			t.Fatal("local Valkey did not answer authenticated PING")
		case <-tick.C:
		}
	}
}

func authenticatedPing(address, password string) bool {
	conn, err := net.DialTimeout("tcp4", address, 100*time.Millisecond)
	if err != nil {
		return false
	}
	defer conn.Close()
	if conn.SetDeadline(time.Now().Add(100*time.Millisecond)) != nil {
		return false
	}
	if _, err := fmt.Fprintf(conn, "*2\r\n$4\r\nAUTH\r\n$%d\r\n%s\r\n", len(password), password); err != nil {
		return false
	}
	read := bufio.NewReader(conn)
	if line, err := read.ReadString('\n'); err != nil || line != "+OK\r\n" {
		return false
	}
	if _, err := io.WriteString(conn, "*1\r\n$4\r\nPING\r\n"); err != nil {
		return false
	}
	line, err := read.ReadString('\n')
	return err == nil && line == "+PONG\r\n"
}

func startNode(t *testing.T, cfg Config) *centrifuge.Node {
	t.Helper()
	node, err := centrifuge.New(centrifuge.Config{})
	if err != nil {
		t.Fatal(err)
	}
	closeShard, err := Attach(node, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		defer closeShard()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := node.Shutdown(ctx); err != nil {
			t.Errorf("shut down Centrifuge: %v", err)
		}
	})
	node.OnConnecting(func(_ context.Context, e centrifuge.ConnectEvent) (centrifuge.ConnectReply, error) {
		if e.Token != "local-synthetic-client" {
			return centrifuge.ConnectReply{}, centrifuge.ErrorPermissionDenied
		}
		return centrifuge.ConnectReply{
			Credentials: &centrifuge.Credentials{UserID: "local-peer"},
			Subscriptions: map[string]centrifuge.SubscribeOptions{
				channelsTopic: {EmitPresence: true, EnableRecovery: true},
			},
		}, nil
	})
	if err := node.Run(); err != nil {
		t.Fatal(err)
	}
	return node
}

type relayReply struct {
	Connect struct {
		Subs map[string]struct {
			Recoverable   bool
			WasRecovering bool `json:"was_recovering"`
			Recovered     bool
			Offset        uint64
			Epoch         string
			Publications  []struct {
				Offset uint64
				Data   json.RawMessage
			}
		}
	}
	ID    int             `json:"id"`
	Error json.RawMessage `json:"error"`
	Push  *struct {
		Channel string `json:"channel"`
		Pub     struct {
			Data   json.RawMessage
			Offset uint64
		}
	} `json:"push"`
}

func subscribeThroughWebSocket(t *testing.T, node *centrifuge.Node, resume map[string]any) (*websocket.Conn, relayReply) {
	t.Helper()
	server := httptest.NewServer(centrifuge.NewWebsocketHandler(node, centrifuge.WebsocketConfig{}))
	t.Cleanup(server.Close)
	dialer := websocket.Dialer{HandshakeTimeout: time.Second}
	ws, _, err := dialer.DialContext(t.Context(), "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ws.Close() })
	if err := ws.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	request := map[string]any{"token": "local-synthetic-client"}
	if resume != nil {
		request["subs"] = map[string]any{channelsTopic: resume}
	}
	if err := ws.WriteJSON(map[string]any{"id": 1, "connect": request}); err != nil {
		t.Fatal(err)
	}
	reply := readBrokerRelay(t, ws)
	if reply.ID != 1 || reply.Error != nil {
		t.Fatalf("subscribe through fixture connect failed: %+v", reply)
	}
	return ws, reply
}

func readBrokerRelay(t *testing.T, conn *websocket.Conn) relayReply {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var msg relayReply
	if err := conn.ReadJSON(&msg); err != nil {
		t.Fatal(err)
	}
	return msg
}
