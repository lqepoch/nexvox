package dynamo

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/centrifugal/protocol"
	"github.com/gorilla/websocket"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

func verifyFormalEventRosterStatus(t *testing.T, ctx context.Context, db *dynamodb.Client, binary string,
	writer map[string]any, trust *x509.CertPool, originAddress string, publicCA []byte, viewer identity.ProtectedActor,
	post func(string, string, string, string, int) map[string]any,
	otherLogin *emulatorAccessToken, machine, viewerSession, peerSession string,
) {
	t.Helper()
	settings := make(map[string]any, len(writer))
	for key, value := range writer {
		settings[key] = value
	}
	// The peer has its own unused World stream, never a second consumer of the writer's checkpoint.
	// 对端使用独立且未使用的世界消息流，不会成为同一检查点的第二个读取方。
	table := localfixture.TableWithGenerationStream(t, ctx, db)
	_, arn, shard, closeStream := openOwnedTableStream(t, ctx, table)
	defer closeStream()
	settings["messages_table"], settings["stream_arn"], settings["shard"] = table, arn, shard
	peer, addr, _ := startOwnedNativeFixture(t, ctx, binary, settings)
	tlsConfig := &tls.Config{RootCAs: trust, MinVersion: tls.VersionTLS13}
	connect := func(call context.Context, network, target string) (net.Conn, error) {
		if network != "tcp" || target != addr {
			return nil, errors.New("refused non-owned status peer")
		}
		return (&net.Dialer{}).DialContext(call, "tcp4", addr)
	}
	dialer := websocket.Dialer{TLSClientConfig: tlsConfig, NetDialContext: connect, Subprotocols: []string{"centrifuge-json"}}
	socket, _, err := dialer.DialContext(ctx, "wss://"+addr+"/connection/websocket", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	_ = socket.SetReadDeadline(time.Now().Add(10 * time.Second))
	connectData, err := protocol.NewJSONCommandEncoder().Encode(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{Token: peerSession}})
	if err != nil || socket.WriteMessage(websocket.TextMessage, connectData) != nil {
		t.Fatal("secondary native socket could not be authenticated")
	}
	_, raw, err := socket.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	reply, err := protocol.NewJSONReplyDecoder(raw).Decode()
	if err != nil || reply.Connect == nil || reply.Error != nil || otherLogin == nil {
		t.Fatal("secondary process rejected the real player session")
	}

	control := httpapi.TimedEventControlPath
	now := time.Now().UTC()
	creation, _ := json.Marshal(map[string]string{"retryKey": "event-status-real", "label": "Status test",
		"opensAt": now.Format(time.RFC3339Nano), "expiresAt": now.Add(time.Minute).Format(time.RFC3339Nano)})
	eventID, _ := post(control, machine, "", string(creation), http.StatusOK)["eventId"].(string)
	if eventID == "" {
		t.Fatal("could not create formal roster-status event")
	}
	other := "timed-outsider-account"
	set := func(account, expected, roster string, grant bool) {
		t.Helper()
		body, _ := json.Marshal(map[string]any{
			"definitionRevision": "1", "expectedMembership": expected, "rosterRevision": roster,
			"present": grant, "subscribe": grant, "send": grant,
		})
		post(control+"/"+eventID+"/members/"+account, machine, "", string(body), http.StatusOK)
	}
	set(viewer.Account.String(), "0", "1", true)
	set(other, "0", "1", true)
	type status struct {
		Account    string
		Connection string
		Activity   string
	}
	observe := func(token string, expect int) map[string]status {
		t.Helper()
		input, _ := json.Marshal(map[string][]string{"accounts": {viewer.Account.String(), other, "unassigned-guess"}})
		out := post(httpapi.TimedEventPlayerPath+"/"+eventID+httpapi.TimedEventRosterStatusSuffix, token, "", string(input), expect)
		if expect != http.StatusOK {
			return nil
		}
		rows := make(map[string]status)
		body, _ := json.Marshal(out["members"])
		var members []status
		if json.Unmarshal(body, &members) != nil {
			t.Fatal("invalid formal roster status result")
		}
		for _, row := range members {
			if row.Account == "unassigned-guess" || rows[row.Account].Account != "" {
				t.Fatal("unassigned or duplicate roster identity was disclosed")
			}
			rows[row.Account] = row
		}
		return rows
	}
	expect := func(wait time.Duration, predicate func(map[string]status) bool) {
		t.Helper()
		end := time.Now().Add(wait)
		for {
			if predicate(observe(viewerSession, http.StatusOK)) {
				return
			}
			if time.Now().After(end) {
				t.Fatal("roster status did not converge to the expected real observation")
			}
			time.Sleep(35 * time.Millisecond)
		}
	}
	expect(5*time.Second, func(rows map[string]status) bool {
		return rows[other].Connection == "connected" && rows[other].Activity == "not_observed" &&
			rows[viewer.Account.String()].Connection == "connected"
	})
	transport := &http.Transport{TLSClientConfig: tlsConfig.Clone(), DialContext: connect}
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{Transport: transport, Timeout: 3 * time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+httpapi.TimedEventPlayerPath+"/"+eventID+"/messages", strings.NewReader(`{"body":"roster activity on a different node"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+peerSession)
	response, err := httpClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("secondary node did not confirm event chat: %d", response.StatusCode)
	}
	expect(3*time.Second, func(rows map[string]status) bool {
		return rows[other].Connection == "connected" && rows[other].Activity == "recent"
	})
	if entry := os.Getenv("NEXVOX_ROSTER_STATUS_SDK_ENTRY"); entry != "" {
		runFormalSDK(t, ctx, entry, os.Getenv("NEXVOX_ROSTER_STATUS_SDK_NODE"), publicCA, map[string]string{
			"origin": "https://" + originAddress, "bearer": viewerSession, "event": eventID,
			"viewer": viewer.Account.String(), "target": other,
		}, "The real TypeScript SDK observed remote chat activity without exposing the unassigned account")
	}

	if err := peer.Process.Kill(); err != nil {
		t.Fatal("could not remove the owned status peer before its observation expired", err)
	}
	_ = peer.Wait()
	expect(2*time.Second, func(rows map[string]status) bool {
		return rows[other].Connection == "unknown" && rows[other].Activity == "recent"
	})
	targetAccount, _ := identity.ParseUserID(other)
	if _, err := db.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(writer["authority_table"].(string)), Key: protectedBindingKey(viewer.Tenant, targetAccount),
		ConditionExpression: aws.String("generation=:issued"), UpdateExpression: aws.String("SET generation=:current"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":issued": protectedUint(1), ":current": protectedUint(2)},
	}); err != nil {
		t.Fatal("could not advance the owned player's authoritative generation", err)
	}
	if _, visible := observe(viewerSession, http.StatusOK)[other]; visible {
		t.Fatal("old roster generation exposed a newer binding")
	}
	set(other, "1", "2", true)
	if row, visible := observe(viewerSession, http.StatusOK)[other]; !visible || row.Activity != "not_observed" {
		t.Fatal("new exact authority inherited an old activity record")
	}
	set(other, "2", "3", false)
	if _, visible := observe(viewerSession, http.StatusOK)[other]; visible {
		t.Fatal("the revoked member remained observable")
	}
	observe(peerSession, http.StatusNotFound)
	t.Log("Two formal nodes distinguished a connected member from recent chat, showed unknown after node loss, isolated stale generation/activity, and hid a revoked roster member")
}
