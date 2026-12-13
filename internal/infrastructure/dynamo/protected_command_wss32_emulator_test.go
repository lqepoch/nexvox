package dynamo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func qualifyProtectedCommandWorld32(t *testing.T, ctx context.Context, client *dynamodb.Client, authority, directory string,
	firstLogin *emulatorAccessToken, first identity.ProtectedActor, address, topic string, dialer websocket.Dialer,
	initialSocket *websocket.Conn, firstToken string, post func(string, string, string, string, int) map[string]any) {
	t.Helper()
	const users, perUser, publications = 4, 8, 8
	sockets := []*websocket.Conn{initialSocket}
	ports := map[int]struct{}{}
	decoders := map[*websocket.Conn]protocol.ReplyDecoder{}
	read := func(conn *websocket.Conn) *protocol.Reply {
		t.Helper()
		if conn.SetReadDeadline(time.Now().Add(2*time.Second)) != nil {
			t.Fatal("failed to bound the calibration read")
		}
		for {
			if decoder := decoders[conn]; decoder != nil {
				reply, err := decoder.Decode()
				if err == nil && reply != nil && reply.Error == nil {
					return reply
				}
				if !errors.Is(err, io.EOF) {
					t.Fatal("incorrect calibration protocol reply", err)
				}
			}
			kind, wire, err := conn.ReadMessage()
			if err != nil || kind != websocket.TextMessage {
				t.Fatal("owned calibration socket did not receive the native reply", err)
			}
			decoders[conn] = protocol.NewJSONReplyDecoder(wire)
		}
	}
	verifyPort := func(conn *websocket.Conn) {
		t.Helper()
		local, ok := conn.LocalAddr().(*net.TCPAddr)
		remote, remoteOK := conn.RemoteAddr().(*net.TCPAddr)
		if !ok || !remoteOK || remote.String() != address || !local.IP.Equal(net.IPv4(127, 0, 0, 1)) || local.Port == 0 ||
			conn.Subprotocol() != "centrifuge-json" {
			t.Fatal("unowned or incorrect native calibration connection")
		}
		if _, dupe := ports[local.Port]; dupe {
			t.Fatal("socket was counted twice")
		}
		ports[local.Port] = struct{}{}
	}
	verifyPort(initialSocket)
	for i := range users {
		token := firstToken
		begin := 0
		if i == 0 {
			begin = 1
		} else {
			login := ownedEmulatorPoolUser(t, firstLogin.emulator, firstLogin.poolID, firstLogin.clientID, fmt.Sprintf("calibration-user-%d", i))
			actor := first
			actor.Account, _ = identity.ParseUserID(fmt.Sprintf("calibration-account-%d", i))
			actor.Character, _ = message.ParseID(fmt.Sprintf("calibration-actor-%d", i))
			active := &types.AttributeValueMemberBOOL{Value: true}
			expires := protectedInt(time.Now().Add(time.Minute).UnixNano())
			bind := protectedBindingKey(actor.Tenant, actor.Account)
			row := protectedActorItem(actor)
			row["pk"], row["sk"], row["schema"], row["active"], row["valid_ns"] = bind["pk"], bind["sk"], str(bindingSchema), active, expires
			issuerSubject := identity.IssuerSubject{Issuer: login.identity.Issuer, Subject: login.identity.Subject}
			key := cognitoBindingKey(issuerSubject)
			link := map[string]types.AttributeValue{"pk": key["pk"], "sk": key["sk"], "schema": str(cognitoBindingSchema),
				"issuer": str(issuerSubject.Issuer), "subject": str(issuerSubject.Subject), "tenant": str(actor.Tenant.String()), "account": str(actor.Account.String()),
				"active": active, "valid_ns": expires}
			for table, item := range map[string]map[string]types.AttributeValue{authority: row, directory: link} {
				if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: item}); err != nil {
					t.Fatal("could not seed one owned calibration identity", err)
				}
			}
			response := post(httpapi.ProtectedExchangePath, login.token, "", fmt.Sprintf(`{"characterId":%q}`, actor.Character.String()), http.StatusCreated)
			token, _ = response["sessionToken"].(string)
			if token == "" {
				t.Fatal("the owned Cognito participant obtained no formal session")
			}
		}
		for j := begin; j < perUser; j++ {
			conn, _, err := dialer.DialContext(ctx, "wss://"+address+"/connection/websocket", nil)
			if err != nil {
				t.Fatal("owned native socket failed", err)
			}
			defer conn.Close()
			verifyPort(conn)
			command := func(c *protocol.Command) *protocol.Reply {
				wire, err := protocol.NewJSONCommandEncoder().Encode(c)
				if err != nil || conn.SetWriteDeadline(time.Now().Add(time.Second)) != nil || conn.WriteMessage(websocket.TextMessage, wire) != nil {
					t.Fatal("owned calibration command could not be sent")
				}
				reply := read(conn)
				if reply.Id != c.Id {
					t.Fatal("owned calibration received a foreign command reply")
				}
				return reply
			}
			if command(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: token}}).Connect == nil ||
				command(&protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topic}}).Subscribe == nil {
				t.Fatal("native client did not establish the authorized calibration route")
			}
			sockets = append(sockets, conn)
		}
	}
	if len(sockets) != users*perUser || len(ports) != len(sockets) {
		t.Fatal("owned calibration sockets were not distinct and complete")
	}
	ids := map[string]string{}
	acks := make([]time.Duration, 0, publications)
	start := time.Now().Add(150 * time.Millisecond)
	const route = "/v1/tenants/command-tenant/worlds/command-world/channels/command-room/messages"
	for i := range publications {
		slot := start.Add(time.Duration(i) * 500 * time.Millisecond)
		if !time.Now().Before(slot) {
			t.Fatal("a missed calibration slot is not retried")
		}
		timer := time.NewTimer(time.Until(slot))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			t.Fatal("owned calibration canceled before scheduled send")
		}
		if time.Since(slot) >= 150*time.Millisecond {
			t.Fatal("scheduled send exceeded its bounded slot")
		}
		body := fmt.Sprintf("protected-native-calibration-%02d", i)
		begin := time.Now()
		reply := post(route, firstToken, body, fmt.Sprintf(`{"body":%q}`, body), http.StatusAccepted)
		acks = append(acks, time.Since(begin))
		id, _ := reply["messageId"].(string)
		if _, duplicate := ids[id]; id == "" || duplicate {
			t.Fatal("invalid native calibration receipt")
		}
		ids[id] = body
	}
	terminal := "protected-native-calibration-end"
	endResponse := post(route, firstToken, terminal, fmt.Sprintf(`{"body":%q}`, terminal), http.StatusAccepted)
	endID, _ := endResponse["messageId"].(string)
	if _, duplicate := ids[endID]; endID == "" || duplicate {
		t.Fatal("invalid native terminal receipt")
	}
	for _, conn := range sockets {
		seen := map[string]struct{}{}
		for range publications {
			reply := read(conn)
			id, body := ownedCalibrationPush(t, reply, topic)
			if wanted, ok := ids[id]; !ok || wanted != body {
				t.Fatal("foreign, missing or out-of-order terminal publication")
			}
			if _, duplicate := seen[id]; duplicate {
				t.Fatal("duplicate native delivery")
			}
			seen[id] = struct{}{}
		}
		if id, body := ownedCalibrationPush(t, read(conn), topic); id != endID || body != terminal {
			t.Fatal("owned subscriber did not reconcile through its terminal marker")
		}
		if _, err := decoders[conn].Decode(); !errors.Is(err, io.EOF) {
			t.Fatal("unexpected extra native reply in the terminal frame")
		}
	}
	slices.Sort(acks)
	t.Logf("protected_local=true transport=wss broker=tls_valkey verified_accounts=%d verified_sockets=%d data_publications=%d data_deliveries=%d terminal_deliveries=%d missing=0 duplicate=0 unexpected=0 through_terminal=true http_ack_samples=%d http_ack_max=%s", users, len(sockets), publications, len(sockets)*publications, len(sockets), len(acks), acks[len(acks)-1])
}

func ownedCalibrationPush(t *testing.T, reply *protocol.Reply, topic string) (string, string) {
	t.Helper()
	var value struct {
		ID   string `json:"message_id"`
		Body string `json:"body"`
	}
	if reply.Push == nil || reply.Push.Channel != topic || reply.Push.Pub == nil ||
		json.Unmarshal(reply.Push.Pub.Data, &value) != nil || value.ID == "" || value.Body == "" {
		t.Fatal("invalid native calibration publication")
	}
	return value.ID, value.Body
}
