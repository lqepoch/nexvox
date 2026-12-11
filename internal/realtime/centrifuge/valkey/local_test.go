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
	peer, _ := subscribeThroughWebSocket(t, b, nil)
	stats, err := a.PresenceStats(channelsTopic)
	if err != nil || stats.NumClients != 1 || stats.NumUsers != 1 {
		t.Fatalf("cross-node presence: %+v; %v", stats, err)
	}

	for i := 1; i <= 3; i++ {
		payload := fmt.Appendf(nil, `{"number":%d}`, i)
		if _, err := a.Publish(channelsTopic, payload, centrifuge.WithHistory(2, time.Minute)); err != nil {
			t.Fatal(err)
		}
		push := readBrokerRelay(t, peer)
		if push.Push == nil || push.Push.Channel != channelsTopic || string(push.Push.Pub.Data) != string(payload) {
			t.Fatalf("wrong cross-node delivery: %+v, expected %s", push.Push, payload)
		}
	}

	history, err := b.History(channelsTopic, centrifuge.WithHistoryFilter(centrifuge.HistoryFilter{Limit: -1}))
	if err != nil || len(history.Publications) != 2 {
		t.Fatalf("bounded cross-node history: %+v; %v", history, err)
	}
	if string(history.Publications[0].Data) != `{"number":2}` ||
		string(history.Publications[1].Data) != `{"number":3}` ||
		history.Publications[0].Offset+1 != history.Publications[1].Offset || history.Epoch == "" {
		t.Fatalf("history payloads or stream position not preserved: %+v", history)
	}

	if err := peer.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Publish(channelsTopic, []byte(`{"number":4}`), centrifuge.WithHistory(2, time.Minute)); err != nil {
		t.Fatal(err)
	}
	_, recovered := subscribeThroughWebSocket(t, b, map[string]any{"recover": true, "epoch": history.Epoch, "offset": history.Offset})
	sub := recovered.Connect.Subs[channelsTopic]
	if !sub.Recovered || len(sub.Publications) != 1 || string(sub.Publications[0].Data) != `{"number":4}` ||
		sub.Publications[0].Offset != history.Offset+1 || sub.Epoch != history.Epoch {
		t.Fatalf("wrong recovery after reconnect: %+v", sub)
	}

	stop()
	if _, err := a.Publish(channelsTopic, []byte(`{"outage":true}`)); err == nil {
		t.Fatal("publish returned success during broker outage")
	}
	if _, err := b.History(channelsTopic); err == nil {
		t.Fatal("history returned success during broker outage")
	}
	t.Log("actual Valkey: two-node WebSocket fanout, cross-node presence, bounded history, reconnect recovery and fail-closed local outage")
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
			Recovered    bool
			Epoch        string
			Publications []struct {
				Offset uint64
				Data   json.RawMessage
			}
		}
	}
	ID    int             `json:"id"`
	Error json.RawMessage `json:"error"`
	Push  *struct {
		Channel string `json:"channel"`
		Pub     struct{ Data json.RawMessage }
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
