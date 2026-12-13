package dynamo

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	stream "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	rtadapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

func TestAWSEmulatorProtectedNativeCommand(t *testing.T) {
	testOwnedNativeCommand(t, "stock")
}

func TestAWSEmulatorProtectedNativePrivateDirectoryCommand(t *testing.T) {
	testOwnedNativeCommand(t, "directory")
}

func TestAWSEmulatorProtectedNativePrivateInbox(t *testing.T) {
	testOwnedNativeCommand(t, "inbox")
}

func TestAWSEmulatorProtectedNativeTimedEventControl(t *testing.T) {
	testOwnedNativeCommand(t, "events")
}

func TestAWSEmulatorProtectedNativeEventRosterStatus(t *testing.T) {
	testOwnedNativeCommand(t, "event-status")
}

func TestAWSEmulatorProtectedNativeLeasedWriter(t *testing.T) {
	testOwnedNativeCommand(t, "leased")
}

func TestAWSEmulatorProtectedNativeDueWriter(t *testing.T) {
	testOwnedNativeCommand(t, "due")
}

func TestAWSEmulatorProtectedNativeSnapshotWriter(t *testing.T) {
	testOwnedNativeCommand(t, "snapshot")
}

func TestAWSEmulatorProtectedNativeSnapshotSharedPosition(t *testing.T) {
	testOwnedNativeCommand(t, "position")
}

func TestAWSEmulatorProtectedNativeWorldReply(t *testing.T) {
	testOwnedNativeCommand(t, "reply")
}

func TestAWSEmulatorProtectedNativeWorldReportReview(t *testing.T) {
	testOwnedNativeCommand(t, "report")
}

func testOwnedNativeCommand(t *testing.T, mode string) {
	t.Helper()
	position := mode == "position"
	inbox := mode == "inbox"
	status := mode == "event-status"
	timed := mode == "events" || status
	replyMode := mode == "reply"
	reportMode := mode == "report"
	dynamic, leased, snapshot := mode == "directory", mode == "leased", mode == "snapshot" || position || replyMode || reportMode
	due := mode == "due" || snapshot
	if runtime.GOOS == "windows" {
		t.Skip("owned child process interrupt is not implemented in the Windows test harness")
	}
	binary := os.Getenv("NEXVOX_PROTECTED_COMMAND")
	brokerBinary := os.Getenv("NEXVOX_DYNAMO_VALKEY_SERVER")
	if binary == "" || brokerBinary == "" || os.Getenv(localfixture.AWSEmulatorDirEnv) == "" {
		t.Skip("requires signed local AWS Emulator, TLS Valkey and the locally built formal executable")
	}
	if !filepath.IsAbs(binary) {
		t.Fatal("formal executable is not an owned absolute path")
	}
	var calibration string
	if !inbox && !timed && !dynamic && !leased && !due {
		calibration = os.Getenv("NEXVOX_PROTECTED_NATIVE_WORLD_CALIBRATION")
	}
	budget := 22 * time.Second
	if due {
		budget = 29 * time.Second
	}
	if snapshot || inbox || timed {
		budget = 35 * time.Second
	}
	if reportMode {
		budget = 60 * time.Second
	}
	switch calibration {
	case "":
	case "wss32":
		budget = 55 * time.Second
	default:
		t.Fatal("unrecognized protected command calibration")
	}
	ctx, cancel := context.WithTimeout(t.Context(), budget)
	defer cancel()
	external := ownedEmulatorAccessToken(t)
	client, closeDynamo, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeDynamo)
	authority, directory := localfixture.Table(t, ctx, client), localfixture.Table(t, ctx, client)
	var messages string
	if due {
		messages = localfixture.Table(t, ctx, client)
	} else {
		messages = localfixture.TableWithGenerationStream(t, ctx, client)
	}
	coverageStart := time.Now().UTC()
	tenant, _ := channel.ParseTenantID("command-tenant")
	world, _ := channel.ParseWorldID("command-world")
	room, _ := channel.ParseChannelID("command-room")
	route, _ := channel.NewWorldChannelKey(tenant, world, room)
	account, _ := identity.ParseUserID("command-account")
	character, _ := message.ParseID("command-character")
	actor := identity.ProtectedActor{Tenant: tenant, World: world, Account: account, Character: character, Generation: 1, Revision: 1}
	expires := protectedInt(time.Now().Add(time.Minute).UnixNano())
	active := &types.AttributeValueMemberBOOL{Value: true}
	actorKey := protectedBindingKey(tenant, account)
	actorRow := protectedActorItem(actor)
	actorRow["pk"], actorRow["sk"], actorRow["schema"], actorRow["active"], actorRow["valid_ns"] = actorKey["pk"], actorKey["sk"], str(bindingSchema), active, expires
	subject := identity.IssuerSubject{Issuer: external.identity.Issuer, Subject: external.identity.Subject}
	dirKey := cognitoBindingKey(subject)
	dirRow := map[string]types.AttributeValue{"pk": dirKey["pk"], "sk": dirKey["sk"], "schema": str(cognitoBindingSchema),
		"issuer": str(subject.Issuer), "subject": str(subject.Subject), "tenant": str(tenant.String()), "account": str(account.String()), "active": active, "valid_ns": expires}
	for table, row := range map[string]map[string]types.AttributeValue{authority: actorRow, directory: dirRow} {
		if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: row}); err != nil {
			t.Fatal(err)
		}
	}
	for _, kind := range []WorldGrantAction{WorldGrantSubscribe, WorldGrantSend} {
		grant, err := NewProtectedWorldGrantOwner(authority, route, kind, client)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := grant.Set(ctx, 0, true); err != nil || got != 1 {
			t.Fatal("owned grant was not provisioned", err)
		}
	}
	var arn, shard string
	var oldDue message.ID
	audienceRev := uint64(1)
	if due {
		oldDue = seedOlderOwnedDue(t, ctx, client, authority, messages, route, actor)
		audienceRev = 2
	} else {
		var closeStreams func()
		_, arn, shard, closeStreams = openOwnedTableStream(t, ctx, messages)
		defer closeStreams()
	}
	valkey := launchOwnedProtectedClaimBroker(t, ctx, brokerBinary)
	cert, trust := ownedProtectedTLS(t)
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	pool := subject.Issuer[strings.LastIndex(subject.Issuer, "/")+1:]
	var privateAuthority, privateMessages string
	var pairConfig map[string]any
	var addReceiver, addSecond func() *emulatorAccessToken
	if !leased && !due && !timed {
		privateAuthority = localfixture.PrivateTestTable(t, ctx, client)
		if inbox {
			privateMessages = localfixture.PrivateInboxTable(t, ctx, client, PrivateInboxIndex, inboxIndexPK, inboxIndexSK)
		} else {
			privateMessages = localfixture.PrivateTestTable(t, ctx, client)
		}
		pairConfig, addReceiver = seedCommandPrivate(t, ctx, client, privateAuthority, privateMessages, actor, external, "receiver")
	}
	var groupTest map[string]string
	var groupTopic string
	var permitGroup, removeGroup func()
	if dynamic || inbox {
		_, addSecond = seedCommandPrivate(t, ctx, client, privateAuthority, privateMessages, actor, external, "other")
		pairConfig["mode"] = "directory-pairs-v1"
		delete(pairConfig, "first")
		delete(pairConfig, "second")
		if dynamic {
			groupTest, groupTopic, permitGroup, removeGroup = seedFormalGroup(t, ctx, client, authority, actor)
		} else {
			var key [32]byte
			if _, err := rand.Read(key[:]); err != nil {
				t.Fatal(err)
			}
			pairConfig["mode"] = "conversation-inbox-v1"
			pairConfig["cursor_key"] = base64.RawURLEncoding.EncodeToString(key[:])
			pairConfig["indexed_since"] = coverageStart.Format(time.RFC3339Nano)
			for _, name := range []string{"receiver", "other"} {
				sender, _ := channel.NewPrivateParticipant(tenant, actor.Account.String())
				peer, _ := channel.NewPrivateParticipant(tenant, "command-"+name)
				senderInc, _ := message.ParseID("command-sender-incarnation")
				peerInc, _ := message.ParseID("command-" + name + "-incarnation")
				row := privateHistoryGrantKey(sender, peer)
				row["schema"], row["tenant"], row["viewer"], row["peer"] = str(privateHistoryGrantSchema), str(tenant.String()), str(sender.Account()), str(peer.Account())
				row["viewer_incarnation"], row["peer_incarnation"], row["revision"], row["allowed"] = str(senderInc.String()), str(peerInc.String()), protectedUint(1), active
				if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &privateAuthority, Item: row}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	settings := map[string]any{
		"emulator_directory": os.Getenv(localfixture.AWSEmulatorDirEnv), "listen": "127.0.0.1:0",
		"tenant": tenant.String(), "world": world.String(), "channel": room.String(),
		"authority_table": authority, "directory_table": directory, "messages_table": messages,
		"pool": pool, "client_id": external.clientID, "scope": testCognitoScope, "stream_arn": arn, "shard": shard,
		"certificate_pem": string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]})),
		"private_key_pem": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})),
		"broker_endpoint": valkey.endpoint, "broker_ca_pem": valkey.ca, "broker_namespace": "protected-world-command",
		"broker_username": "default", "broker_password": valkey.password,
	}
	var machineToken string
	var outsider *emulatorAccessToken
	var reportFixture ownedReportFixture

	if leased {
		settings["world_role"] = "leased-writer-v1"
	} else if due {
		settings["world_role"] = "owned-due-writer-v1"
		if snapshot {
			settings["world_role"] = "owned-snapshot-writer-v1"
			settings["snapshot_from"] = coverageStart.Format(time.RFC3339Nano)
			if replyMode {
				settings["world_reply_enabled"] = true
				outsider = ownedEmulatorPoolUser(t, external.emulator, external.poolID, external.clientID, "formal-world-reply-peer")
				seedTimedOutsider(t, ctx, client, authority, directory, actor, outsider)
			}
			if reportMode {
				reportFixture = seedOwnedReportReview(t, ctx, client, authority, route, actor.Account, external)
				settings["world_reports"] = reportFixture.config
			}
			if position {
				settings["snapshot_position_sync"] = "owned-native-v1"
			}
		}
		delete(settings, "stream_arn")
		delete(settings, "shard")
	} else if timed {
		id, token := ownedEventMachineClient(t, ctx, external)
		machineToken = token
		outsider = ownedEmulatorPoolUser(t, external.emulator, external.poolID, external.clientID, "formal-timed-outsider")
		seedTimedOutsider(t, ctx, client, authority, directory, actor, outsider)
		writer, _ := message.ParseID("formal-timed-event-writer")
		scope, _ := channel.NewWorldScope(tenant, world)
		control, err := NewTimedEventControl(client, authority, scope, writer, 1)
		if err != nil {
			t.Fatal(err)
		}
		row := timedEventWriterKey(scope, writer)
		for field, value := range control.writerAttributes() {
			row[field] = value
		}
		if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &authority, Item: row}); err != nil {
			t.Fatal("owned formal event authority could not be provisioned", err)
		}
		settings["timed_events"] = map[string]any{
			"app_client_id": id, "scope": ownedMachineScope, "writer_id": writer.String(), "writer_epoch": "1",
			"member_status_enabled": status,
		}
	} else if inbox {
		settings["private_inbox"] = pairConfig
	} else {
		settings["private_test"] = pairConfig
	}
	if groupTest != nil {
		settings["group_test"] = groupTest
	}
	cmd, address, errOut := startOwnedNativeFixture(t, ctx, binary, settings)
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: trust, MinVersion: tls.VersionTLS13},
		DialContext: func(ctx context.Context, n, target string) (net.Conn, error) {
			if n != "tcp" || target != address {
				return nil, errors.New("non-owned test address")
			}
			return (&net.Dialer{}).DialContext(ctx, "tcp4", address)
		}}
	t.Cleanup(transport.CloseIdleConnections)
	httpClient := &http.Client{Transport: transport, Timeout: 3 * time.Second}
	post := func(path, token, idem, content string, expect int) map[string]any {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+address+path, strings.NewReader(content))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		if idem != "" {
			req.Header.Set("Idempotency-Key", idem)
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != expect {
			t.Fatalf("the real command returned %d, wanted %d", resp.StatusCode, expect)
		}
		out := make(map[string]any)
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	if timed {
		verifyFormalTimedEventControl(t, post, external.token, machineToken)
	}

	if inbox {
		verifyFormalPrivateInbox(t, ctx, client, privateAuthority, privateMessages, actor, cert.Certificate[0], address, post, external, addReceiver, addSecond)
		if err := cmd.Process.Signal(os.Interrupt); err != nil {
			t.Fatal(err)
		}
		if err := cmd.Wait(); err != nil || errOut.Len() != 0 {
			t.Fatal("formal inbox executable did not terminate cleanly", err)
		}
		return
	}

	started := time.Now()
	exchange := post(httpapi.ProtectedExchangePath, external.token, "", `{"characterId":"command-character"}`, http.StatusCreated)
	token, _ := exchange["sessionToken"].(string)
	expiryText, _ := exchange["expiresAt"].(string)
	expiry, err := time.Parse(time.RFC3339Nano, expiryText)
	if token == "" || err != nil || expiry.Before(started.Add(20*time.Second)) || expiry.After(time.Now().Add(30*time.Second)) {
		t.Fatal("actual command did not exchange the Cognito credential within the bounded local session lifetime")
	}
	dialer := websocket.Dialer{TLSClientConfig: transport.TLSClientConfig.Clone(), NetDialContext: transport.DialContext, Subprotocols: []string{"centrifuge-json"}}
	socket, _, err := dialer.DialContext(ctx, "wss://"+address+"/connection/websocket", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	readBudget := 6 * time.Second
	if due || timed {
		readBudget = 17 * time.Second
	}
	_ = socket.SetReadDeadline(time.Now().Add(readBudget))
	read := func() *protocol.Reply {
		t.Helper()
		kind, data, err := socket.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			t.Fatal("native command wire did not respond", err)
		}
		reply, err := protocol.NewJSONReplyDecoder(data).Decode()
		if err != nil || reply == nil {
			t.Fatal("invalid native reply", err)
		}
		return reply
	}
	command := func(x *protocol.Command) *protocol.Reply {
		t.Helper()
		data, err := protocol.NewJSONCommandEncoder().Encode(x)
		if err != nil || socket.WriteMessage(websocket.TextMessage, data) != nil {
			t.Fatal("native command could not be written")
		}
		reply := read()
		if reply.Id != x.Id {
			t.Fatal("native reply id mismatch")
		}
		return reply
	}
	if c := command(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: token}}); c.Connect == nil || c.Error != nil {
		t.Fatal("formal command rejected its protected session")
	}
	topic, _ := worldruntime.AudienceTopic(route, audienceRev)
	deniedResume := command(&protocol.Command{Id: 90, Subscribe: &protocol.SubscribeRequest{
		Channel: topic, Recover: true, Epoch: "owned-unapproved-position", Offset: 1,
	}})
	if deniedResume.Error == nil || deniedResume.Subscribe != nil {
		t.Fatal("formal protected command did not deny an unapproved native resume")
	}
	t.Log("Formal protected command denied native recovery while keeping the original socket")
	if s := command(&protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topic}}); s.Subscribe == nil || s.Error != nil {
		t.Fatal("formal command rejected its exact audience grant")
	}
	if s := command(&protocol.Command{Id: 3, Subscribe: &protocol.SubscribeRequest{Channel: "foreign"}}); s.Error == nil {
		t.Fatal("formal command admitted an unrelated topic")
	}
	if timed {
		get := func(path, bearer string, expect int) map[string]any {
			t.Helper()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+address+path, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+bearer)
			resp, err := httpClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != expect {
				t.Fatalf("event GET returned %d, wanted %d", resp.StatusCode, expect)
			}
			out := make(map[string]any)
			if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
				t.Fatal(err)
			}
			return out
		}
		peerSession := post(httpapi.ProtectedExchangePath, outsider.token, "", `{"characterId":"timed-outsider-character"}`, http.StatusCreated)
		peer, _ := peerSession["sessionToken"].(string)
		if peer == "" || peer == token {
			t.Fatal("could not establish an independent player session")
		}
		if status {
			verifyFormalEventRosterStatus(t, ctx, client, binary, settings, trust, address, cert.Certificate[0], actor, post, outsider, machineToken, token, peer)
			finishOwnedNativeCommand(t, cmd, socket, errOut)
			return
		}

		peerSocket, _, err := dialer.DialContext(ctx, "wss://"+address+"/connection/websocket", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer peerSocket.Close()
		_ = peerSocket.SetReadDeadline(time.Now().Add(13 * time.Second))
		peerCommand := func(input *protocol.Command) *protocol.Reply {
			t.Helper()
			data, err := protocol.NewJSONCommandEncoder().Encode(input)
			if err != nil || peerSocket.WriteMessage(websocket.TextMessage, data) != nil {
				t.Fatal("outsider native command could not be written")
			}
			kind, wire, err := peerSocket.ReadMessage()
			if err != nil || kind != websocket.TextMessage {
				t.Fatal("outsider did not receive a native reply", err)
			}
			reply, err := protocol.NewJSONReplyDecoder(wire).Decode()
			if err != nil || reply == nil || reply.Id != input.Id {
				t.Fatal("outsider received an invalid reply", err)
			}
			return reply
		}
		if r := peerCommand(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: peer}}); r.Error != nil || r.Connect == nil {
			t.Fatal("independent player could not connect")
		}
		denyPeer := func(topic string) {
			t.Helper()
			if r := peerCommand(&protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topic}}); r.Error == nil {
				t.Fatal("independent unassigned player obtained a subscription")
			}
		}
		verifyFormalTimedEventDataPlane(t, ctx, client, authority, actor, post, get, command, read, machineToken, token, peer, topic, address, cert.Certificate[0], valkey, denyPeer)
		_ = peerSocket.Close()

		finishOwnedNativeCommand(t, cmd, socket, errOut)
		return
	}

	var gateway *websocket.Conn
	var stopGateway func()
	if !dynamic && !due && calibration == "" {
		gateway, stopGateway = startOwnedWorldGateway(t, ctx, binary, settings, trust, token, topic)
		defer gateway.Close()
	}
	id, _ := post("/v1/tenants/command-tenant/worlds/command-world/channels/command-room/messages", token, "owned-command-delivery", `{"body":"native command exact body"}`, http.StatusAccepted)["messageId"].(string)
	frame := read()
	if id == "" || frame.Push == nil || frame.Push.Channel != topic || frame.Push.Pub == nil ||
		!bytes.Contains(frame.Push.Pub.Data, []byte(id)) || !bytes.Contains(frame.Push.Pub.Data, []byte("native command exact body")) {
		t.Fatal("formal command did not deliver the accepted receipt")
	}
	if gateway != nil {
		kind, data, err := gateway.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			t.Fatal("gateway did not receive the writer publication", err)
		}
		reply, err := protocol.NewJSONReplyDecoder(data).Decode()
		if err != nil || reply == nil || reply.Push == nil || reply.Push.Channel != topic || reply.Push.Pub == nil ||
			!bytes.Equal(reply.Push.Pub.Data, frame.Push.Pub.Data) {
			t.Fatal("writer and gateway did not receive the same protected publication", err)
		}
		stopGateway()
		t.Log("Separate receiver-only gateway received the exact writer frame without message table or stream inputs")
	}
	if due {
		verifyOwnedDueNativeDelivery(t, ctx, client, authority, messages, route, oldDue, id, audienceRev)
		if replyMode {
			verifyFormalWorldReply(t, ctx, client, authority, route, outsider.token, token, id, oldDue, topic, address,
				cert.Certificate[0], post, dialer, read)
		} else if reportMode {
			verifyFormalWorldReport(t, ctx, client, authority, route, token, external.token, id, post, reportFixture, httpClient, address, cert.Certificate[0])
		} else if snapshot {
			verifyFormalOwnedSnapshotBootstrap(t, ctx, client, authority, route, token, external.token, topic, id, oldDue, post, dialer, address, read)
			if position {
				verifyFormalOwnedSnapshotPosition(t, ctx, valkey, socket, dialer, address, token, topic, post)
			}
		} else {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+address+httpapi.ProtectedWorldBootstrapPath, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+token)
			resp, err := httpClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusNotFound {
				t.Fatal("normal owned writer unexpectedly mounted the bootstrap endpoint")
			}
		}
		if s := command(&protocol.Command{Id: 91, Subscribe: &protocol.SubscribeRequest{Channel: "foreign"}}); s.Error == nil {
			t.Fatal("retained socket did not keep its original protected admission")
		}
		finishOwnedNativeCommand(t, cmd, socket, errOut)
		t.Log("Formal owned due writer delivered to the retained native WSS without Streams and held the predecessor audience")
		return
	}
	if leased {
		verifyFormalLeaseCheckpoint(t, ctx, client, authority, messages, arn, shard, route, id)
		finishOwnedNativeCommand(t, cmd, socket, errOut)
		t.Log("Formal leased writer delivered to the retained native WSS and persisted the physical shard checkpoint")
		return
	}

	if dynamic {
		if s := command(&protocol.Command{Id: 4, Subscribe: &protocol.SubscribeRequest{Channel: groupTopic}}); s.Subscribe == nil || s.Error != nil {
			t.Fatal("formal command rejected its exact separately authorized group subscription")
		}
		const groupBody = `{"body":"exact ephemeral group body"}`
		post(httpapi.GroupTestSendPath, token, "", groupBody, http.StatusNotFound)
		permitGroup()
		post(httpapi.GroupTestSendPath, token, "unsupported", groupBody, http.StatusBadRequest)
		post(httpapi.GroupTestSendPath, token, "", `{"body":"not allowed","sender_id":"spoof"}`, http.StatusBadRequest)
		accepted := post(httpapi.GroupTestSendPath, token, "", groupBody, http.StatusOK)
		groupID, _ := accepted["messageId"].(string)
		groupFrame := read()
		if groupID == "" || accepted["delivery"] != "ephemeral" || groupFrame.Push == nil ||
			groupFrame.Push.Channel != groupTopic || groupFrame.Push.Pub == nil {
			t.Fatal("formal command did not return and deliver the exact ephemeral group frame")
		}
		var seen map[string]any
		if json.Unmarshal(groupFrame.Push.Pub.Data, &seen) != nil || seen["message_id"] != groupID ||
			seen["sender_id"] != account.String() || seen["body"] != "exact ephemeral group body" {
			t.Fatal("formal command group publication did not attribute its signed actor")
		}
		removeGroup()
		post(httpapi.GroupTestSendPath, token, "", groupBody, http.StatusNotFound)
		worldAgain := post("/v1/tenants/command-tenant/worlds/command-world/channels/command-room/messages", token, "world-after-owned-group-removal", `{"body":"World survives group removal"}`, http.StatusAccepted)
		worldID, _ := worldAgain["messageId"].(string)
		worldFrame := read()
		if worldID == "" || worldFrame.Push == nil || worldFrame.Push.Channel != topic || worldFrame.Push.Pub == nil ||
			!bytes.Contains(worldFrame.Push.Pub.Data, []byte(worldID)) {
			t.Fatal("group removal affected independently authorized World delivery")
		}
		t.Log("Built protected emulator command required separate group-send authority, delivered an attributed ephemeral frame and retained World after signed group removal")
	}
	privateToken, _ := post(httpapi.PrivateTestExchangePath, external.token, "", `{"characterId":"command-character"}`, http.StatusCreated)["sessionToken"].(string)
	const privatePayload = `{"peer":"receiver-ref","retryKey":"private-command-send","body":"exact offline command body"}`
	post(httpapi.PrivateTestSendPath, token, "", privatePayload, http.StatusUnauthorized)
	if dynamic {
		post(httpapi.GroupTestSendPath, privateToken, "", `{"body":"wrong private profile"}`, http.StatusNotFound)
	}
	receiptID, _ := post(httpapi.PrivateTestSendPath, privateToken, "", privatePayload, http.StatusOK)["messageId"].(string)
	if receiptID == "" {
		t.Fatal("formal command did not durably accept the private send")
	}
	if got := post(httpapi.PrivateTestSendPath, privateToken, "", privatePayload, http.StatusOK)["messageId"]; got != receiptID {
		t.Fatal("the formal command did not preserve its private receipt on exact replay")
	}
	var secondID string
	if dynamic {
		const payload = `{"peer":"other-ref","retryKey":"private-command-send","body":"different offline command body"}`
		secondID, _ = post(httpapi.PrivateTestSendPath, privateToken, "", payload, http.StatusOK)["messageId"].(string)
		if secondID == "" || secondID == receiptID {
			t.Fatal("formal command did not accept the separate independently authorized conversation")
		}
		post(httpapi.PrivateTestSendPath, privateToken, "", `{"peer":"unknown-ref","retryKey":"private-command-send","body":"unroutable"}`, http.StatusNotFound)
	}
	verifyRecipient := func(login *emulatorAccessToken, character, expectedID, body string) (string, string) {
		t.Helper()
		receiverToken, _ := post(httpapi.PrivateTestExchangePath, login.token, "", `{"characterId":"`+character+`"}`, http.StatusCreated)["sessionToken"].(string)
		items, ok := post(httpapi.PrivateTestRecentPath, receiverToken, "", `{"peer":"sender-ref","limit":1}`, http.StatusOK)["messages"].([]any)
		if !ok || len(items) != 1 {
			t.Fatal("formal command did not return the exact private history window")
		}
		item, ok := items[0].(map[string]any)
		if !ok || item["messageId"] != expectedID || item["body"] != body {
			t.Fatal("fresh recipient did not read only its exact message")
		}
		reference, _ := item["readReference"].(string)
		if dynamic != (reference != "") {
			t.Fatal("the marker reference was not restricted to the directory profile")
		}
		return receiverToken, reference
	}
	firstRecipient := addReceiver()
	firstToken, firstReference := verifyRecipient(firstRecipient, "receiver-character", receiptID, "exact offline command body")
	if dynamic {
		secondToken, secondReference := verifyRecipient(addSecond(), "other-character", secondID, "different offline command body")
		ackBody := func(ref string) string { return `{"peer":"sender-ref","readReference":"` + ref + `"}` }
		post(httpapi.PrivateTestAcknowledgePath, token, "", ackBody(firstReference), http.StatusUnauthorized)
		post(httpapi.PrivateTestAcknowledgePath, secondToken, "", ackBody(firstReference), http.StatusNotFound)
		anotherSession, _ := post(httpapi.PrivateTestExchangePath, firstRecipient.token, "", `{"characterId":"receiver-character"}`, http.StatusCreated)["sessionToken"].(string)
		post(httpapi.PrivateTestAcknowledgePath, anotherSession, "", ackBody(firstReference), http.StatusNotFound)
		leading := "A"
		if firstReference[0] == 'A' {
			leading = "B"
		}
		post(httpapi.PrivateTestAcknowledgePath, firstToken, "", ackBody(leading+firstReference[1:]), http.StatusNotFound)
		for range 2 {
			if got := post(httpapi.PrivateTestAcknowledgePath, firstToken, "", ackBody(firstReference), http.StatusOK)["marked"]; got != true {
				t.Fatal("formal directory marker did not acknowledge exact retry")
			}
		}
		if got := post(httpapi.PrivateTestAcknowledgePath, secondToken, "", ackBody(secondReference), http.StatusOK)["marked"]; got != true {
			t.Fatal("second authorized recipient could not independently acknowledge")
		}
		t.Log("Formal protected emulator command routed two offline conversations and confined read acknowledgement to each exact private session")
	} else {
		resp, err := httpClient.Get("https://" + address + httpapi.PrivateTestAcknowledgePath)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatal("fixed-pair profile mounted the directory-only marker path")
		}
		other, err := httpClient.Get("https://" + address + httpapi.GroupTestSendPath)
		if err != nil {
			t.Fatal(err)
		}
		_ = other.Body.Close()
		if other.StatusCode != http.StatusNotFound {
			t.Fatal("default protected command mounted an unconfigured group path")
		}
	}
	if calibration == "wss32" {
		qualifyProtectedCommandWorld32(t, ctx, client, authority, directory, external, actor, address, topic, dialer, socket, token, post)
	}
	finishOwnedNativeCommand(t, cmd, socket, errOut)
	t.Log("Built formal executable served and drained the owned Cognito, DynamoDB Streams, TLS Valkey and WebSocket profile")
}

func finishOwnedNativeCommand(t *testing.T, cmd *exec.Cmd, socket *websocket.Conn, errOut *bytes.Buffer) {
	t.Helper()
	if err := cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	_, _, err := socket.ReadMessage()
	var closed *websocket.CloseError
	if !errors.As(err, &closed) || closed.Code != 3001 {
		t.Fatal("formal command did not perform native graceful closure", err)
	}
	if err := cmd.Wait(); err != nil || errOut.Len() != 0 {
		t.Fatal("formal command did not terminate cleanly", err)
	}
}

func verifyFormalLeaseCheckpoint(t *testing.T, ctx context.Context, client *dynamodb.Client, authority, messages, arn, shard string, route channel.WorldChannelKey, id string) {
	t.Helper()
	var target string
	awaitOwnedStreamRecord(t, ctx, messages, func(record stream.Record) bool {
		wake, ok, err := DecodeProtectedWorldWake(record)
		if err != nil {
			t.Fatal(err)
		}
		if !ok || wake.Route != route || wake.MessageID.String() != id {
			return false
		}
		target = aws.ToString(record.Dynamodb.SequenceNumber)
		return true
	})
	leases, err := newProtectedShardLeases(client, authority, messages, arn, 0)
	if err != nil {
		t.Fatal(err)
	}
	until, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	for until.Err() == nil {
		cursor, err := leases.read(until, shard)
		if err != nil {
			t.Fatal(err)
		}
		if cursor.epoch > 0 && strings.HasPrefix(cursor.owner, "formal-emulator-leased-writer-") && (cursor.sequence == target || protectedSequenceAfter(cursor.sequence, target)) {
			return
		}
		select {
		case <-until.Done():
		case <-time.After(20 * time.Millisecond):
		}
	}
	t.Fatal("the formal writer did not durably checkpoint the delivered wake")
}

func startOwnedNativeFixture(t *testing.T, ctx context.Context, binary string, settings map[string]any) (*exec.Cmd, string, *bytes.Buffer) {
	t.Helper()
	cfg, err := json.Marshal(settings)
	if err != nil {
		t.Fatal(err)
	}
	errOut := new(bytes.Buffer)
	cmd := exec.CommandContext(ctx, binary, "--mode", "protected-emulator", "--stdin-config")
	cmd.Stdin, cmd.Stderr = bytes.NewReader(cfg), errOut
	stdout, err := cmd.StdoutPipe()
	if err != nil || cmd.Start() != nil {
		t.Fatal("could not start the actual command")
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	line, err := bufio.NewReader(stdout).ReadString('\n')
	address, ok := strings.CutPrefix(strings.TrimSpace(line), "protected emulator listening on https://")
	parsed, parseErr := netip.ParseAddrPort(address)
	if err != nil || !ok || parseErr != nil || parsed.Addr() != netip.MustParseAddr("127.0.0.1") || parsed.Port() == 0 {
		t.Fatal("actual protected command did not bind the required local profile", err)
	}
	return cmd, address, errOut
}

func startOwnedWorldGateway(t *testing.T, ctx context.Context, binary string, writer map[string]any,
	trust *x509.CertPool, token, topic string) (*websocket.Conn, func()) {
	t.Helper()
	settings := maps.Clone(writer)
	for _, key := range []string{"messages_table", "stream_arn", "shard", "group_test", "private_test"} {
		delete(settings, key)
	}
	settings["world_role"] = "gateway-v1"
	cmd, address, errOut := startOwnedNativeFixture(t, ctx, binary, settings)
	tlsConfig := &tls.Config{RootCAs: trust, MinVersion: tls.VersionTLS13}
	dial := func(call context.Context, network, target string) (net.Conn, error) {
		if network != "tcp" || target != address {
			return nil, errors.New("non-owned gateway test address")
		}
		return (&net.Dialer{}).DialContext(call, "tcp4", address)
	}
	httpTransport := &http.Transport{TLSClientConfig: tlsConfig.Clone(), DialContext: dial}
	t.Cleanup(httpTransport.CloseIdleConnections)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"https://"+address+"/v1/tenants/command-tenant/worlds/command-world/channels/command-room/messages",
		strings.NewReader(`{"body":"must not be accepted"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "gateway-must-not-write")
	res, err := (&http.Client{Transport: httpTransport, Timeout: 3 * time.Second}).Do(req)
	if err != nil {
		t.Fatal("gateway rejection was not observed", err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusNotFound {
		t.Fatal("receive-only gateway mounted the send endpoint")
	}
	dialer := websocket.Dialer{TLSClientConfig: tlsConfig, NetDialContext: dial, Subprotocols: []string{"centrifuge-json"}}
	socket, _, err := dialer.DialContext(ctx, "wss://"+address+"/connection/websocket", nil)
	if err != nil {
		t.Fatal("gateway socket is unavailable", err)
	}
	t.Cleanup(func() { _ = socket.Close() })
	_ = socket.SetReadDeadline(time.Now().Add(6 * time.Second))
	for _, request := range []*protocol.Command{
		{Id: 1, Connect: &protocol.ConnectRequest{Token: token}},
		{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topic}},
	} {
		data, err := protocol.NewJSONCommandEncoder().Encode(request)
		if err != nil || socket.WriteMessage(websocket.TextMessage, data) != nil {
			t.Fatal("gateway socket command was not written")
		}
		kind, frame, err := socket.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			t.Fatal("gateway did not answer the socket command", err)
		}
		reply, err := protocol.NewJSONReplyDecoder(frame).Decode()
		if err != nil || reply == nil || reply.Id != request.Id || reply.Error != nil ||
			request.Connect != nil && reply.Connect == nil || request.Subscribe != nil && reply.Subscribe == nil {
			t.Fatal("gateway did not authorize the exact sealed session and topic", err)
		}
	}
	return socket, func() {
		if err := cmd.Process.Signal(os.Interrupt); err != nil {
			t.Fatal(err)
		}
		_, _, err := socket.ReadMessage()
		var closed *websocket.CloseError
		if !errors.As(err, &closed) || closed.Code != 3001 {
			t.Fatal("gateway did not drain its native socket", err)
		}
		if err := cmd.Wait(); err != nil || errOut.Len() != 0 {
			t.Fatal("gateway did not terminate cleanly", err)
		}
	}
}

func seedCommandPrivate(t *testing.T, ctx context.Context, client *dynamodb.Client, authority, messages string, actor identity.ProtectedActor, issuer *emulatorAccessToken, name string) (map[string]any, func() *emulatorAccessToken) {
	t.Helper()
	tenant := actor.Tenant
	sender, _ := channel.NewPrivateParticipant(tenant, actor.Account.String())
	receiver, _ := channel.NewPrivateParticipant(tenant, "command-"+name)
	senderRef, _ := privatepolicy.ParsePeerReference("sender-ref")
	receiverRef, _ := privatepolicy.ParsePeerReference(name + "-ref")
	senderInc, _ := message.ParseID("command-sender-incarnation")
	receiverInc, _ := message.ParseID("command-" + name + "-incarnation")
	writer, _ := message.ParseID("command-private-writer")
	put := func(row map[string]types.AttributeValue) {
		t.Helper()
		if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &authority, Item: row}); err != nil {
			t.Fatal("private fixture authority could not be provisioned", err)
		}
	}
	active := &types.AttributeValueMemberBOOL{Value: true}
	seedMember := func(account channel.PrivateParticipant, ref privatepolicy.PeerReference, inc message.ID) {
		row := privatePeerAccountKey(account)
		row["schema"], row["tenant"], row["account"], row["incarnation"] = str(privatePeerAccountSchema), str(tenant.String()), str(account.Account()), str(inc.String())
		row["active"], row["revision"] = active, protectedUint(1)
		put(row)
		row = privatePeerAliasKey(tenant, ref)
		row["schema"], row["tenant"], row["account"], row["incarnation"] = str(privatePeerAliasSchema), str(tenant.String()), str(account.Account()), str(inc.String())
		row["reference"], row["active"], row["revision"] = str(ref.String()), active, protectedUint(1)
		put(row)
	}
	seedMember(sender, senderRef, senderInc)
	seedMember(receiver, receiverRef, receiverInc)
	bindSubject := func(who identity.ProtectedActor, inc message.ID, login *emulatorAccessToken) {
		row := protectedActorItem(who)
		key := protectedBindingKey(tenant, who.Account)
		row["pk"], row["sk"], row["schema"], row["active"], row["valid_ns"] = key["pk"], key["sk"], str(bindingSchema), active, protectedInt(time.Now().Add(time.Minute).UnixNano())
		put(row)
		tag, err := privateCognitoTag(identity.IssuerSubject{Issuer: login.identity.Issuer, Subject: login.identity.Subject})
		if err != nil {
			t.Fatal(err)
		}
		row = privateSenderDirectoryKey(tenant, tag)
		row["schema"], row["tenant"], row["account"], row["incarnation"] = str(privateSenderDirectorySchema), str(tenant.String()), str(who.Account.String()), str(inc.String())
		row["directory_tag"], row["active"], row["revision"] = str(tag.String()), active, protectedUint(1)
		put(row)
	}
	bindSubject(actor, senderInc, issuer)
	pair, _ := channel.NewPrivatePair(sender, receiver)
	row := privateSendGrantKey(privatemessage.Scope{Actor: sender, Peer: receiver, Pair: pair})
	row["schema"], row["tenant"], row["sender"], row["recipient"] = str(privateSendGrantSchema), str(tenant.String()), str(sender.Account()), str(receiver.Account())
	row["sender_incarnation"], row["recipient_incarnation"], row["revision"], row["allowed"] = str(senderInc.String()), str(receiverInc.String()), protectedUint(1), active
	put(row)
	row = privateSendWriterKey(tenant, writer)
	row["schema"], row["tenant"], row["writer"], row["epoch"], row["enabled"] = str(privateSendWriterSchema), str(tenant.String()), str(writer.String()), protectedUint(1), active
	put(row)
	for _, direction := range [][2]channel.PrivateParticipant{{sender, receiver}, {receiver, sender}} {
		row = privateBlockKey(direction[0], direction[1])
		row["schema"], row["profile"], row["tenant"], row["owner"], row["peer"] = str(privateBlockSchema), str("explicit-block-only"), str(tenant.String()), str(direction[0].Account()), str(direction[1].Account())
		row["revision"], row["blocked"], row["timed_mute"] = protectedUint(1), &types.AttributeValueMemberBOOL{}, &types.AttributeValueMemberBOOL{}
		put(row)
	}
	row = privateHistoryGrantKey(receiver, sender)
	row["schema"], row["tenant"], row["viewer"], row["peer"] = str(privateHistoryGrantSchema), str(tenant.String()), str(receiver.Account()), str(sender.Account())
	row["viewer_incarnation"], row["peer_incarnation"], row["revision"], row["allowed"] = str(receiverInc.String()), str(senderInc.String()), protectedUint(1), active
	put(row)
	return map[string]any{
		"mode": "fixed-pair-v1", "authority_table": authority, "messages_table": messages, "writer_id": writer.String(), "writer_epoch": "1",
		"first":  map[string]string{"account": sender.Account(), "reference": senderRef.String(), "incarnation": senderInc.String()},
		"second": map[string]string{"account": receiver.Account(), "reference": receiverRef.String(), "incarnation": receiverInc.String()},
	}, func() *emulatorAccessToken {
		t.Helper()
		rows, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: &authority, ConsistentRead: aws.Bool(true)})
		if err != nil || rows == nil || len(rows.LastEvaluatedKey) != 0 {
			t.Fatal("could not establish the receiver had no session before commit")
		}
		for _, item := range rows.Items {
			if getString(item, "schema") == issuedSchema && getString(item, "account") == receiver.Account() {
				t.Fatal("the receiver had a private session before the offline acceptance")
			}
		}
		login := ownedEmulatorPoolUser(t, issuer.emulator, issuer.poolID, issuer.clientID, "command-offline-"+name)
		bob := actor
		bob.Account, _ = identity.ParseUserID(receiver.Account())
		bob.Character, _ = message.ParseID(name + "-character")
		bindSubject(bob, receiverInc, login)
		return login
	}
}

func seedFormalGroup(t *testing.T, ctx context.Context, client *dynamodb.Client, table string, actor identity.ProtectedActor) (map[string]string, string, func(), func()) {
	t.Helper()
	route, err := channel.ParseWorldRoutingKey(channel.KindGuild, actor.Tenant.String(), actor.World.String(), "owned-command-guild")
	if err != nil {
		t.Fatal(err)
	}
	provider, err := NewProtectedGroupSubscription(table, client)
	if err != nil {
		t.Fatal(err)
	}
	topic, err := rtadapter.NewOwnedGroup(route, provider.Observe, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	writer, _ := message.ParseID("owned-command-group-remover")
	removal, err := NewGroupRemovalOwner(table, client, route, writer, 1)
	if err != nil {
		t.Fatal(err)
	}
	row := func(key map[string]types.AttributeValue, schema string) map[string]types.AttributeValue {
		key["schema"], key["tenant"], key["world"] = str(schema), str(actor.Tenant.String()), str(actor.World.String())
		key["kind"], key["channel"] = protectedUint(uint64(route.Kind())), str(route.ID().String())
		return key
	}
	actorRow := func(key map[string]types.AttributeValue, schema string) map[string]types.AttributeValue {
		key = row(key, schema)
		key["account"], key["character"] = str(actor.Account.String()), str(actor.Character.String())
		key["generation"], key["binding_revision"] = protectedUint(uint64(actor.Generation)), protectedUint(actor.Revision)
		key["definition_revision"], key["revision"] = protectedUint(1), protectedUint(1)
		return key
	}
	put := func(row map[string]types.AttributeValue) {
		t.Helper()
		if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: row}); err != nil {
			t.Fatal("owned exact group authority could not be provisioned", err)
		}
	}
	yes := &types.AttributeValueMemberBOOL{Value: true}
	definition := row(protectedGroupDefinitionKey(route), protectedGroupDefinitionSchema)
	definition["revision"], definition["active"] = protectedUint(1), yes
	put(definition)
	member := actorRow(protectedGroupMemberKey(route, actor.Account), protectedGroupMemberSchema)
	member["present"], member["subscribe"] = yes, yes
	put(member)
	control := row(protectedGroupWriterKey(route, writer), protectedGroupWriterSchema)
	control["owner"], control["epoch"], control["enabled"] = str(writer.String()), protectedUint(1), yes
	put(control)
	return map[string]string{"mode": "single-ephemeral-v1", "kind": "guild", "channel": route.ID().String()}, topic.Topic(), func() {
			t.Helper()
			grant := actorRow(protectedGroupSendKey(route, actor.Account), protectedGroupSendSchema)
			grant["allowed"], grant["member_revision"] = yes, protectedUint(1)
			put(grant)
		}, func() {
			t.Helper()
			if revision, err := removal.Revoke(ctx, actor, 1, 1); revision != 2 || err != nil {
				t.Fatal("could not commit owned exact group removal for the formal command", err)
			}
		}
}

func seedOlderOwnedDue(t *testing.T, ctx context.Context, client *dynamodb.Client, authority, messages string,
	route channel.WorldChannelKey, actor identity.ProtectedActor,
) message.ID {
	t.Helper()
	store, err := NewSessionAuthority(authority, client)
	if err != nil {
		t.Fatal(err)
	}
	verifier, signed := signedProtectedCredential(t)
	issuer, _ := message.ParseID("owned-due-fixture-issuer")
	audience, _ := message.ParseID("owned-due-fixture-audience")
	identities, err := identity.NewProtectedSessions(protectedAccountFixture{verifier, actor.Tenant, actor.Account}, store,
		identity.SessionConfig{Tenant: actor.Tenant, Issuer: issuer, Audience: audience, Lifetime: 25 * time.Second, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	token, _, err := identities.Exchange(ctx, signed, actor.Character)
	if err != nil {
		t.Fatal("could not establish the older owned audience witness", err)
	}
	ref, err := identities.Bind(ctx, token.Reveal())
	if err != nil {
		t.Fatal(err)
	}
	proof, err := ref.WorldSendFence(ctx, route)
	if err != nil {
		t.Fatal(err)
	}
	repo, err := NewRepository(client, messages)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := NewAudienceFencedProtectedWorldAppender(repo, authority)
	if err != nil {
		t.Fatal(err)
	}
	var old message.ID
	for i := range 1024 {
		id, _ := message.ParseID(fmt.Sprintf("older-owned-audience-%d", i))
		if protectedDueLane(route, id, true) == 0 {
			old = id
			break
		}
	}
	if old.String() == "" {
		t.Fatal("could not select the first owned repair lane")
	}
	env, _ := message.NewEnvelope(old, "old audience must not appear", time.Now())
	if _, err := writer.Append(ctx, proof, route, "older-owned-due", env); err != nil {
		t.Fatal("could not commit the predecessor audience candidate", err)
	}
	owner, err := NewProtectedWorldGrantOwner(authority, route, WorldGrantSubscribe, client)
	if err != nil {
		t.Fatal(err)
	}
	if revision, err := owner.Set(ctx, 1, true); err != nil || revision != 2 {
		t.Fatal("owned repair could not advance the independently authorized audience", err)
	}
	return old
}

func verifyOwnedDueNativeDelivery(t *testing.T, ctx context.Context, client *dynamodb.Client,
	authority, messages string, route channel.WorldChannelKey, old message.ID, raw string, revision uint64,
) {
	t.Helper()
	id, _ := message.ParseID(raw)
	owners, err := newProtectedDueOwners(client, authority, messages, route, 0)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &authority, Key: owners.key(), ConsistentRead: aws.Bool(true)})
	if err != nil || owner == nil || getString(owner.Item, "schema") != protectedDueOwnerSchema || !strings.HasPrefix(getString(owner.Item, "owner"), "owned-audience-due-") {
		t.Fatal("formal command did not own the independent repair lease", err)
	}
	read := func(id message.ID) map[string]types.AttributeValue {
		t.Helper()
		_, pk := protectedWorldAddresses(route.Tenant(), id)
		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &messages, Key: map[string]types.AttributeValue{
			"pk": str(pk), "sk": str(outboxSK),
		}, ConsistentRead: aws.Bool(true)})
		if err != nil || out == nil {
			t.Fatal("could not read the audience-bound outbox state", err)
		}
		return out.Item
	}
	deadline, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		row := read(id)
		if getString(row, "state") == "broker-confirmed" && protectedReadUint(row["audience_revision"]) == revision {
			break
		}
		select {
		case <-deadline.Done():
			t.Fatal("formal due writer did not persist exact broker confirmation")
		case <-tick.C:
		}
	}
	prior := read(old)
	if getString(prior, "state") != "pending" || protectedReadUint(prior["audience_revision"]) != revision-1 {
		t.Fatal("automatic repair crossed the stored viewer audience boundary")
	}
	table, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &messages})
	if err != nil || table == nil || table.Table == nil || aws.ToString(table.Table.LatestStreamArn) != "" {
		t.Fatal("the owned due-only delivery unexpectedly depended on a message Stream", err)
	}
}

func verifyFormalOwnedSnapshotBootstrap(t *testing.T, ctx context.Context, client *dynamodb.Client,
	authority string, route channel.WorldChannelKey, bearer, external, topic, accepted string, predecessor message.ID,
	post func(string, string, string, string, int) map[string]any, dialer websocket.Dialer, address string, read func() *protocol.Reply,
) {
	t.Helper()
	post(httpapi.ProtectedWorldBootstrapPath, external, "", "", http.StatusUnauthorized)
	post(httpapi.ProtectedWorldBootstrapPath, bearer, "", "", http.StatusNotFound)
	readGrant, err := NewProtectedWorldGrantOwner(authority, route, WorldGrantHistory, client)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readGrant.Set(ctx, 0, true); err != nil {
		t.Fatal(err)
	}
	boot := post(httpapi.ProtectedWorldBootstrapPath, bearer, "", "", http.StatusOK)
	epoch, epochOK := boot["epoch"].(string)
	offset, offsetOK := boot["offset"].(float64)
	ticket, ticketOK := boot["subscriptionToken"].(string)
	rows, rowsOK := boot["messages"].([]any)
	if boot["channel"] != topic || !epochOK || epoch == "" || !offsetOK || offset < 1 || !ticketOK || ticket == "" ||
		!rowsOK || len(rows) != 1 {
		t.Fatal("the owned formal endpoint did not produce the exact authorized bootstrap shape")
	}
	data, ok := rows[0].(map[string]any)
	if !ok || data["messageId"] != accepted || data["messageId"] == predecessor.String() || data["body"] != "native command exact body" {
		t.Fatal("formal bootstrap crossed its previous viewer revision or lost the exact current body")
	}
	const sendPath = "/v1/tenants/command-tenant/worlds/command-world/channels/command-room/messages"
	later, _ := post(sendPath, bearer, "owned-formal-snapshot-overlap", `{"body":"accepted after formal bootstrap"}`, http.StatusAccepted)["messageId"].(string)
	old := read()
	if later == "" || old.Push == nil || old.Push.Channel != topic || old.Push.Pub == nil || !bytes.Contains(old.Push.Pub.Data, []byte(later)) {
		t.Fatal("the original socket missed the exact post-bootstrap message")
	}
	fresh, _, err := dialer.DialContext(ctx, "wss://"+address+"/connection/websocket", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	exchange := func(cmd *protocol.Command) *protocol.Reply {
		t.Helper()
		data, err := protocol.NewJSONCommandEncoder().Encode(cmd)
		if err != nil || fresh.WriteMessage(websocket.TextMessage, data) != nil {
			t.Fatal("could not write the formal bootstrap recovery command")
		}
		_ = fresh.SetReadDeadline(time.Now().Add(3 * time.Second))
		kind, incoming, err := fresh.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			t.Fatal("could not read the formal bootstrap recovery reply", err)
		}
		reply, err := protocol.NewJSONReplyDecoder(incoming).Decode()
		if err != nil || reply == nil || reply.Id != cmd.Id || reply.Error != nil {
			t.Fatal("formal bootstrap recovery reply did not match its authorized command")
		}
		return reply
	}
	if exchange(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: bearer}}).Connect == nil {
		t.Fatal("formal bootstrap bearer did not connect")
	}
	recovered := exchange(&protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{
		Channel: topic, Token: ticket, Recover: true, Epoch: epoch, Offset: uint64(offset),
	}})
	if recovered.Subscribe == nil || !recovered.Subscribe.Recovered || len(recovered.Subscribe.Publications) != 1 ||
		!bytes.Contains(recovered.Subscribe.Publications[0].Data, []byte(later)) {
		t.Fatal("formal bootstrap did not recover the exact post-snapshot message")
	}
	if _, err := readGrant.Set(ctx, 1, false); err != nil {
		t.Fatal(err)
	}
	post(httpapi.ProtectedWorldBootstrapPath, bearer, "", "", http.StatusNotFound)
	t.Log("Formal signed World bootstrap returned one authorized durable snapshot and recovered the next native WSS publication")
}

func verifyFormalOwnedSnapshotPosition(t *testing.T, ctx context.Context, fixture ownedBrokerLaunch, first *websocket.Conn,
	dialer websocket.Dialer, address, token, topic string, post func(string, string, string, string, int) map[string]any,
) {
	t.Helper()
	second, _, err := dialer.DialContext(ctx, "wss://"+address+"/connection/websocket", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	read := func(conn *websocket.Conn) *protocol.Reply {
		t.Helper()
		_ = conn.SetReadDeadline(time.Now().Add(6 * time.Second))
		kind, raw, err := conn.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			t.Fatal("could not read shared-position wire reply", err)
		}
		decoded, err := protocol.NewJSONReplyDecoder(raw).Decode()
		if err != nil || decoded == nil {
			t.Fatal("invalid shared-position wire reply", err)
		}
		return decoded
	}
	do := func(conn *websocket.Conn, req *protocol.Command) *protocol.Reply {
		t.Helper()
		raw, err := protocol.NewJSONCommandEncoder().Encode(req)
		if err != nil || conn.WriteMessage(websocket.TextMessage, raw) != nil {
			t.Fatal("could not send shared-position wire command")
		}
		reply := read(conn)
		if reply.Id != req.Id || reply.Error != nil {
			t.Fatal("the owned shared-position subscription was rejected")
		}
		return reply
	}
	if do(second, &protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: token}}).Connect == nil {
		t.Fatal("second owned WSS did not authenticate")
	}
	initial := do(second, &protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topic}}).Subscribe
	if initial == nil || !initial.Positioned || !initial.Recoverable || initial.Epoch == "" || initial.Offset < 2 {
		t.Fatal("second owned WSS did not obtain the current native stream position")
	}

	// Advance only the local broker history, without a live publication.
	// 只推进本地中间件历史，不发送实时消息。
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(fixture.ca)) {
		t.Fatal("could not trust the owned TLS Valkey")
	}
	shard, err := upstream.NewRedisShard(nil, upstream.RedisShardConfig{Address: fixture.endpoint, User: "default",
		Password: fixture.password, TLSConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots},
		ConnectTimeout: time.Second, IOTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer shard.Close()
	writerNode, err := upstream.New(upstream.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer writerNode.Shutdown(ctx)
	writer, err := upstream.NewRedisBroker(writerNode, upstream.RedisBrokerConfig{
		Prefix: "protected-world-command", Shards: []*upstream.RedisShard{shard}, SkipPubSub: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close(ctx)
	progress, err := writer.Publish(topic, []byte(`{"body":"withheld-local-gap-marker"}`), upstream.PublishOptions{
		HistorySize: 64, HistoryTTL: 20 * time.Second,
	})
	if err != nil || progress.StreamPosition.Epoch != initial.Epoch || progress.StreamPosition.Offset != initial.Offset+1 {
		t.Fatal("owned broker history did not advance the exact positioned stream", err)
	}
	for _, conn := range []*websocket.Conn{first, second} {
		r := read(conn)
		if r.Push == nil || r.Push.Channel != topic || r.Push.Unsubscribe == nil || r.Push.Pub != nil ||
			r.Push.Unsubscribe.Code != upstream.UnsubscribeCodeInsufficient {
			t.Fatal("a protected client did not receive native insufficient-state without the withheld frame")
		}
		if again := do(conn, &protocol.Command{Id: 93, Subscribe: &protocol.SubscribeRequest{Channel: topic}}).Subscribe; again == nil {
			t.Fatal("the original WSS did not subscribe again after the exact gap")
		}
	}
	const sendPath = "/v1/tenants/command-tenant/worlds/command-world/channels/command-room/messages"
	accepted, _ := post(sendPath, token, "owned-shared-position-after-gap", `{"body":"owned native after the position gap"}`, http.StatusAccepted)["messageId"].(string)
	for _, conn := range []*websocket.Conn{first, second} {
		r := read(conn)
		if accepted == "" || r.Push == nil || r.Push.Channel != topic || r.Push.Pub == nil ||
			!bytes.Contains(r.Push.Pub.Data, []byte(accepted)) ||
			!bytes.Contains(r.Push.Pub.Data, []byte("owned native after the position gap")) {
			t.Fatal("resubscribed exact protected WSS did not receive the next authoritative frame")
		}
	}
	t.Log("Formal signed World shared position withheld the local gap and recovered live delivery on both retained sockets")
}
