// Command host exposes the actual NexVox localchat composition for a synthetic SDK proof.
// host 命令将真实 NexVox localchat 组合暴露给模拟 SDK 验证。
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/dispatch"
	"github.com/lqepoch/nexvox/internal/app/localchat"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

const fixtureBody = "interop 原文 😀"
const wsPath = "/connection/websocket"
const budget = 4 * time.Second

var fixtureTime = time.Date(2026, 12, 11, 12, 0, 0, 7, time.UTC)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "supply one private fixture output path")
		os.Exit(2)
	}
	if err := run(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, "interop fixture failed:", err)
		os.Exit(1)
	}
}

func capability() (string, error) {
	var buffer [24]byte
	if _, err := rand.Read(buffer[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buffer[:]), nil
}

func writeFixture(destination, endpoint, allow, deny string) error {
	// Create the file privately and publish its name only after writing all inputs.
	// 私下创建文件，写完全部输入数据后才使路径可读取。
	temp, err := os.CreateTemp(filepath.Dir(destination), ".interop-*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	_, writeErr := fmt.Fprintln(temp, endpoint+"\n"+allow+"\n"+deny)
	if err := errors.Join(writeErr, temp.Close()); err != nil {
		return err
	}
	return os.Rename(temp.Name(), destination)
}

func run(fixtureFile string) (result error) {
	allow, err := capability()
	if err != nil {
		return err
	}
	deny, err := capability()
	if err != nil {
		return err
	}
	tenant, err := channel.ParseTenantID("tenant-a")
	if err != nil {
		return err
	}
	world, err := channel.ParseWorldID("world-a")
	if err != nil {
		return err
	}
	ch, err := channel.ParseChannelID("chat")
	if err != nil {
		return err
	}
	scope, err := channel.NewWorldChannelKey(tenant, world, ch)
	if err != nil {
		return err
	}

	approved := send.VerifiedActor{Tenant: tenant, Subject: "interop-user"}
	restricted := send.VerifiedActor{Tenant: tenant, Subject: "restricted-user"}
	var sequence atomic.Uint64
	var publishes, rejects, subscriptions atomic.Uint64
	var unavailableHistory [3]atomic.Uint64
	verify := func(ctx context.Context, token string) (localchat.Identity, error) {
		if err := ctx.Err(); err != nil {
			return localchat.Identity{}, err
		}
		actor := approved
		switch {
		case subtle.ConstantTimeCompare([]byte(token), []byte(allow)) == 1:
		case subtle.ConstantTimeCompare([]byte(token), []byte(deny)) == 1:
			actor = restricted
		default:
			return localchat.Identity{}, httpapi.ErrUnauthenticated
		}
		return localchat.Identity{Actor: actor, ExpiresAt: time.Now().Add(2 * time.Minute)}, nil
	}
	readHistory, err := fixtureHistory(scope, approved, verify, func(sdk int) { unavailableHistory[sdk].Add(1) })
	if err != nil {
		return err
	}
	app, err := localchat.New(localchat.Config{
		Memory: memory.Config{MaxRecords: 16, MaxAttempts: 2, Now: time.Now},
		Send: send.Config{Timeout: time.Second, Now: func() time.Time { return fixtureTime },
			NewID: func(context.Context) (message.ID, error) {
				return message.ParseID(fmt.Sprintf("interop-%04d", sequence.Add(1)))
			}},
		Dispatch: dispatch.Config{Tenant: tenant, WorkerID: "interop-worker", BatchSize: 4,
			Lease: time.Second, PublishTimeout: time.Millisecond * 200, RetryDelay: time.Millisecond * 10},
		Verify: verify,
		Check: func(ctx context.Context, actor send.VerifiedActor, route channel.WorldChannelKey, action authorization.Action) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if route != scope {
				return authorization.ErrDenied
			}
			if actor == approved && action == authorization.Subscribe {
				subscriptions.Add(1)
				return nil
			}
			if actor == approved && action == authorization.Publish {
				publishes.Add(1)
				return nil
			}
			if actor == restricted && action == authorization.Publish {
				rejects.Add(1)
			}
			return authorization.ErrDenied
		},
	})
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.Handle("POST "+httpapi.SendMessagePath, app.SendHandler())
	mux.Handle("GET "+httpapi.ListMessagesPath, readHistory)
	mux.Handle("GET "+wsPath, app.WebSocketHandler())
	server := &http.Server{Handler: mux, ReadHeaderTimeout: budget, ReadTimeout: budget,
		WriteTimeout: budget, IdleTimeout: budget, MaxHeaderBytes: 8192}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		result = errors.Join(result, app.Close(ctx), server.Shutdown(ctx))
	}()
	listen, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return err
	}
	exited := make(chan error, 1)
	go func() { exited <- server.Serve(listen) }()
	endpoint := listen.Addr().String()
	ws, topic, err := subscribe(endpoint, scope, allow)
	if err != nil {
		return err
	}
	defer ws.Close()
	if err := writeFixture(fixtureFile, "http://"+endpoint, allow, deny); err != nil {
		return err
	}
	// Announce readiness after the stock subscriber and private fixture are both ready.
	// 真实订阅者与私有输入文件都准备后，才发出就绪信号。
	fmt.Println("nexvox-rest-ready")
	// Only the parent process can trigger verification; it is not an HTTP endpoint.
	// 仅父进程可触发验证；未开放为 HTTP 接口。
	scanner := bufio.NewScanner(os.Stdin)
	if !scanner.Scan() {
		return errors.New("no verification command")
	}
	command, id, found := strings.Cut(scanner.Text(), " ")
	if _, err := message.ParseID(id); !found || command != "verify" || err != nil {
		return errors.New("invalid verification command")
	}
	if publishes.Load() != 9 || rejects.Load() != 3 || subscriptions.Load() != 1 {
		return fmt.Errorf("unexpected policy checks: accepted=%d denied=%d subscriptions=%d",
			publishes.Load(), rejects.Load(), subscriptions.Load())
	}
	for sdk, name := range []string{"TypeScript", "C#", "C++"} {
		if got := unavailableHistory[sdk].Load(); got != 1 {
			return fmt.Errorf("expected one unavailable history authority call for %s, got %d", name, got)
		}
	}
	if err := verifyPublication(app, ws, topic, id); err != nil {
		return err
	}
	select {
	case err := <-exited:
		return fmt.Errorf("listener ended before verification completed: %w", err)
	default:
	}
	fmt.Printf("One acknowledged Go outbox claim; observed matching Centrifuge WebSocket publication %s.\n", id)
	return nil
}

type wsFrame struct {
	ID    int             `json:"id"`
	Error json.RawMessage `json:"error"`
	Push  *struct {
		Channel string `json:"channel"`
		Pub     *struct {
			Data json.RawMessage `json:"data"`
		} `json:"pub"`
	} `json:"push"`
}

func subscribe(endpoint string, route channel.WorldChannelKey, allow string) (*websocket.Conn, string, error) {
	topic, err := centrifuge.WorldTopic(route)
	if err != nil {
		return nil, "", err
	}
	dialer := websocket.Dialer{HandshakeTimeout: budget}
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	ws, _, err := dialer.DialContext(ctx, "ws://"+endpoint+wsPath, nil)
	if err != nil {
		return nil, "", err
	}
	for i, command := range []map[string]any{
		{"id": 1, "connect": map[string]string{"token": allow}},
		{"id": 2, "subscribe": map[string]string{"channel": topic}},
	} {
		_ = ws.SetReadDeadline(time.Now().Add(budget))
		_ = ws.SetWriteDeadline(time.Now().Add(budget))
		var reply wsFrame
		if err := ws.WriteJSON(command); err != nil {
			ws.Close()
			return nil, "", err
		}
		if err := ws.ReadJSON(&reply); err != nil || reply.ID != i+1 || len(reply.Error) != 0 {
			ws.Close()
			return nil, "", errors.New("actual websocket did not authenticate and subscribe")
		}
	}
	return ws, topic, nil
}

func verifyPublication(app *localchat.Chat, ws *websocket.Conn, topic, receiptID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	first, err := app.DispatchOnce(ctx)
	if err != nil || first != (dispatch.Stats{Claimed: 1, Acknowledged: 1}) {
		return fmt.Errorf("dispatch did not acknowledge exactly one claim: %+v, %v", first, err)
	}
	_ = ws.SetReadDeadline(time.Now().Add(budget))
	var frame wsFrame
	if err := ws.ReadJSON(&frame); err != nil || frame.Push == nil || frame.Push.Pub == nil || frame.Push.Channel != topic {
		return errors.New("expected a real Centrifuge publication")
	}
	var data struct {
		MessageID  string    `json:"message_id"`
		Body       string    `json:"body"`
		AcceptedAt time.Time `json:"accepted_at"`
	}
	if err := json.Unmarshal(frame.Push.Pub.Data, &data); err != nil ||
		data.MessageID != receiptID || data.Body != fixtureBody || !data.AcceptedAt.Equal(fixtureTime) {
		return errors.New("websocket publication and cross-SDK receipt do not match")
	}
	if again, err := app.DispatchOnce(ctx); err != nil || again != (dispatch.Stats{}) {
		return fmt.Errorf("replay or denial queued additional work: %+v, %v", again, err)
	}
	return nil
}
