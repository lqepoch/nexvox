package dynamo

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func verifyFormalWorldReply(t *testing.T, ctx context.Context, client *dynamodb.Client, authority string,
	route channel.WorldChannelKey, login, sender, original string, previousAudience message.ID, topic, address string, ca []byte,
	post func(string, string, string, string, int) map[string]any, dialer websocket.Dialer, readSender func() *protocol.Reply,
) {
	t.Helper()
	const sendPath = "/v1/tenants/command-tenant/worlds/command-world/channels/command-room/messages"
	readGrant, err := NewProtectedWorldGrantOwner(authority, route, WorldGrantHistory, client)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readGrant.Set(ctx, 0, true); err != nil {
		t.Fatal(err)
	}
	peer, _ := post(httpapi.ProtectedExchangePath, login, "", `{"characterId":"timed-outsider-character"}`, http.StatusCreated)["sessionToken"].(string)
	if peer == "" || peer == sender {
		t.Fatal("World reply requires two independently authenticated players")
	}
	boot := post(httpapi.ProtectedWorldBootstrapPath, peer, "", "", http.StatusOK)
	open := func(credential string) (*websocket.Conn, func() *protocol.Reply, func(*protocol.Command) *protocol.Reply) {
		t.Helper()
		ws, _, err := dialer.DialContext(ctx, "wss://"+address+"/connection/websocket", nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ws.Close() })
		read := func() *protocol.Reply {
			t.Helper()
			for {
				_ = ws.SetReadDeadline(time.Now().Add(8 * time.Second))
				kind, wire, err := ws.ReadMessage()
				if err != nil || kind != websocket.TextMessage {
					t.Fatal("formal World reply WebSocket did not respond", err)
				}
				if bytes.Equal(wire, []byte("{}")) {
					if err := ws.WriteMessage(websocket.TextMessage, []byte("{}")); err != nil {
						t.Fatal(err)
					}
					continue
				}
				out, err := protocol.NewJSONReplyDecoder(wire).Decode()
				if err != nil || out == nil {
					t.Fatal("bad formal World reply WebSocket response", err)
				}
				return out
			}
		}
		command := func(cmd *protocol.Command) *protocol.Reply {
			t.Helper()
			data, err := protocol.NewJSONCommandEncoder().Encode(cmd)
			if err != nil || ws.WriteMessage(websocket.TextMessage, data) != nil {
				t.Fatal("could not write World reply WebSocket command")
			}
			result := read()
			if result.Id != cmd.Id || result.Error != nil {
				t.Fatal("formal World reply WebSocket command was not admitted")
			}
			return result
		}
		if command(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: credential}}).Connect == nil {
			t.Fatal("independent protected connection did not authenticate")
		}
		return ws, read, command
	}
	peerSocket, readPeer, subscribePeer := open(peer)
	if subscribePeer(&protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topic}}).Subscribe == nil {
		t.Fatal("peer could not subscribe to exact World")
	}
	body, _ := json.Marshal(map[string]string{"body": "an exact reply", "replyTo": original})
	unknown, _ := json.Marshal(map[string]string{"body": "cannot resolve", "replyTo": previousAudience.String()})
	post(sendPath, sender, "different-audience", string(unknown), http.StatusNotFound)
	reply, _ := post(sendPath, sender, "exact-reply", string(body), http.StatusAccepted)["messageId"].(string)
	if reply == "" || reply == original ||
		post(sendPath, sender, "exact-reply", string(body), http.StatusAccepted)["messageId"] != reply {
		t.Fatal("reply failed exact authorized idempotent replay")
	}
	assertFrame := func(data []byte) {
		t.Helper()
		var frame map[string]any
		if json.Unmarshal(data, &frame) != nil || len(frame) != 4 ||
			frame["message_id"] != reply || frame["body"] != "an exact reply" || frame["reply"] != true ||
			bytes.Contains(data, []byte(original)) || bytes.Contains(data, []byte("native command exact body")) {
			t.Fatal("native World reply exposed original content or lost its safe marker")
		}
	}
	for _, received := range []*protocol.Reply{readSender(), readPeer()} {
		if received.Push == nil || received.Push.Channel != topic || received.Push.Pub == nil {
			t.Fatal("native World reply was not published on the exact topic")
		}
		assertFrame(received.Push.Pub.Data)
	}
	contextInput, _ := json.Marshal(map[string]string{"replyId": reply})
	contextRow := post(httpapi.ProtectedWorldReplyContextPath, peer, "", string(contextInput), http.StatusOK)
	if len(contextRow) != 3 || contextRow["messageId"] != original || contextRow["body"] != "native command exact body" {
		t.Fatal("formal reply context did not resolve the exact original")
	}
	originalInput, _ := json.Marshal(map[string]string{"replyId": original})
	post(httpapi.ProtectedWorldReplyContextPath, peer, "", string(originalInput), http.StatusNotFound)
	_ = peerSocket.Close()
	recoveredSocket, _, recoverPeer := open(peer)
	defer recoveredSocket.Close()
	recovered := recoverPeer(&protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{
		Channel: topic, Recover: true, Token: boot["subscriptionToken"].(string), Epoch: boot["epoch"].(string), Offset: uint64(boot["offset"].(float64)),
	}})
	if recovered.Subscribe == nil || !recovered.Subscribe.Recovered || len(recovered.Subscribe.Publications) != 1 {
		t.Fatal("reconnected player did not recover the exact reply")
	}
	assertFrame(recovered.Subscribe.Publications[0].Data)
	if entry := os.Getenv("NEXVOX_WORLD_REPLY_SDK_ENTRY"); entry != "" {
		runFormalSDK(t, ctx, entry, os.Getenv("NEXVOX_WORLD_REPLY_SDK_NODE"), ca, map[string]string{
			"origin": "https://" + address, "bearer": peer, "sender": sender, "reply": reply, "original": original,
			"tenant": route.Tenant().String(), "world": route.World().String(), "channel": route.Channel().String(),
		}, "The real TypeScript SDK replayed the exact reply and opened its authorized original")
	}
	if _, err := readGrant.Set(ctx, 1, false); err != nil {
		t.Fatal(err)
	}
	post(httpapi.ProtectedWorldReplyContextPath, peer, "", string(contextInput), http.StatusNotFound)
	post(sendPath, sender, "exact-reply", string(body), http.StatusNotFound)
	t.Log("Two independently authenticated WSS clients observed the reply without original metadata, recovered it, and could no longer read or replay after history revocation")
}
