package dynamo

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/publication"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	rtadapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

func verifyFormalTimedEventDataPlane(t *testing.T, ctx context.Context, db *dynamodb.Client, table string,
	actor identity.ProtectedActor,
	post func(string, string, string, string, int) map[string]any,
	get func(string, string, int) map[string]any,
	command func(*protocol.Command) *protocol.Reply,
	read func() *protocol.Reply,
	machine, player, outsider, worldTopic, address string, ca []byte, broker ownedBrokerLaunch, denyPeer func(string),
) {
	t.Helper()
	format := func(value map[string]any) string {
		t.Helper()
		b, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	now := time.Now().UTC()
	end := now.Add(6 * time.Second)
	control := httpapi.TimedEventControlPath
	created := post(control, machine, "", format(map[string]any{
		"retryKey": "live-timed-event", "label": "Timed night market",
		"opensAt": now.Format(time.RFC3339Nano), "expiresAt": end.Format(time.RFC3339Nano),
	}), http.StatusOK)
	id, _ := created["eventId"].(string)
	route, err := channel.ParseWorldRoutingKey(channel.KindEvent, actor.Tenant.String(), actor.World.String(), id)
	if err != nil {
		t.Fatal("formal program did not create an exact event identity", err)
	}
	eventTopic, err := rtadapter.TimedEventTopic(route)
	if err != nil {
		t.Fatal(err)
	}
	events := httpapi.TimedEventPlayerPath
	get(events+"/"+id, player, http.StatusNotFound)
	if r := command(&protocol.Command{Id: 105, Subscribe: &protocol.SubscribeRequest{Channel: eventTopic}}); r.Error == nil {
		t.Fatal("player without membership subscribed to the event")
	}
	if listed, _ := get(events, player, http.StatusOK)["events"].([]any); len(listed) != 0 {
		t.Fatal("unauthorized event leaked through discovery")
	}
	roster := format(map[string]any{
		"definitionRevision": "1", "expectedMembership": "0", "rosterRevision": "1",
		"present": true, "subscribe": true, "send": true,
	})
	endpoint := control + "/" + id + "/members/" + actor.Account.String()
	post(endpoint, player, "", roster, http.StatusUnauthorized)
	result := post(endpoint, machine, "", roster, http.StatusOK)
	if result["membershipRevision"] != "1" || post(endpoint, machine, "", roster, http.StatusOK)["membershipRevision"] != "1" {
		t.Fatal("workload membership or exact replay did not preserve one version")
	}
	get(events+"/"+id, outsider, http.StatusNotFound)
	post(events+"/"+id+"/messages", outsider, "", `{"body":"outsider must not send"}`, http.StatusNotFound)
	if hidden, _ := get(events, outsider, http.StatusOK)["events"].([]any); len(hidden) != 0 {
		t.Fatal("the independent unassigned player saw discovery metadata")
	}
	denyPeer(eventTopic)

	detail := get(events+"/"+id, player, http.StatusOK)
	if detail["topic"] != eventTopic || detail["label"] != "Timed night market" || detail["eventId"] != id {
		t.Fatal("player did not discover the exact current event")
	}
	listed, _ := get(events, player, http.StatusOK)["events"].([]any)
	if len(listed) != 1 || listed[0].(map[string]any)["eventId"] != id {
		t.Fatal("authorized event was missing from bounded discovery")
	}
	if r := command(&protocol.Command{Id: 106, Subscribe: &protocol.SubscribeRequest{Channel: eventTopic}}); r.Error != nil || r.Subscribe == nil {
		t.Fatal("eligible player could not subscribe")
	}
	var msgID string
	if entry := os.Getenv("NEXVOX_TIMED_EVENT_SDK_ENTRY"); entry != "" {
		runFormalSDK(t, ctx, entry, os.Getenv("NEXVOX_TIMED_EVENT_SDK_NODE"), ca, map[string]string{
			"origin": "https://" + address, "bearer": player, "event": id, "topic": eventTopic,
		}, "The real TypeScript SDK discovered and sent to the authorized timed event")
	} else {
		sent := post(events+"/"+id+"/messages", player, "", `{"body":"night market has opened"}`, http.StatusOK)
		msgID, _ = sent["messageId"].(string)
		if msgID == "" || sent["delivery"] != "ephemeral" {
			t.Fatal("formal timed event didn't return an ephemeral receipt")
		}
	}
	push := read().Push
	if push == nil || push.Channel != eventTopic || push.Pub == nil || !bytes.Contains(push.Pub.Data, []byte("night market has opened")) ||
		(msgID != "" && !bytes.Contains(push.Pub.Data, []byte(msgID))) {
		t.Fatal("native socket did not receive the exact timed event publication")
	}
	inject := newOwnedLateEventPublisher(t, broker)

	timer := time.NewTimer(time.Until(end.Add(40 * time.Millisecond)))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal("owned fixture expired before event cutoff")
	}
	get(events+"/"+id, player, http.StatusNotFound)
	post(events+"/"+id+"/messages", player, "", `{"body":"must stay private after cutoff"}`, http.StatusNotFound)
	if listed, _ := get(events, player, http.StatusOK)["events"].([]any); len(listed) != 0 {
		t.Fatal("expired event remained discoverable")
	}
	for _, key := range []map[string]types.AttributeValue{
		protectedGroupDefinitionKey(route), timedEventViewerKey(route, actor.Account, end),
	} {
		row, err := db.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, Key: key, ConsistentRead: aws.Bool(true)})
		if err != nil || row == nil || len(row.Item) == 0 {
			t.Fatal("cutoff was not tested with both stale rows still retained", err)
		}
	}
	lateID, _ := message.ParseID("late-event-broker-canary")
	late, _ := message.NewEnvelope(lateID, "late event must never leave the socket", time.Now())
	payload, err := publication.EncodeGroupPlayerV2(route, actor.Account.String(), late)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := inject.Publish(eventTopic, payload); err != nil {
		t.Fatal("could not put the delayed canary into the owned broker", err)
	}
	time.Sleep(180 * time.Millisecond)

	worldPath := "/v1/tenants/command-tenant/worlds/command-world/channels/command-room/messages"
	world := post(worldPath, player, "world-after-event-cutoff", `{"body":"world remains live after event expiry"}`, http.StatusAccepted)
	worldID, _ := world["messageId"].(string)
	push = read().Push
	if worldID == "" || push == nil || push.Channel != worldTopic || push.Pub == nil || !bytes.Contains(push.Pub.Data, []byte(worldID)) {
		t.Fatal("the original socket did not retain its independent World route after event cutoff")
	}
	now = time.Now().UTC()
	another := post(control, machine, "", format(map[string]any{
		"retryKey": "authorization-separation-event", "label": "Read only event",
		"opensAt": now.Format(time.RFC3339Nano), "expiresAt": now.Add(time.Minute).Format(time.RFC3339Nano),
	}), http.StatusOK)
	second, _ := another["eventId"].(string)
	membership := control + "/" + second + "/members/" + actor.Account.String()
	readOnly := format(map[string]any{
		"definitionRevision": "1", "expectedMembership": "0", "rosterRevision": "1",
		"present": true, "subscribe": true, "send": false,
	})
	post(membership, machine, "", readOnly, http.StatusOK)
	get(events+"/"+second, player, http.StatusOK)
	post(events+"/"+second+"/messages", player, "", `{"body":"subscribe is not publish permission"}`, http.StatusNotFound)
	removed := format(map[string]any{
		"definitionRevision": "1", "expectedMembership": "1", "rosterRevision": "2",
		"present": false, "subscribe": false, "send": false,
	})
	post(membership, machine, "", removed, http.StatusOK)
	post(membership, machine, "", readOnly, http.StatusConflict)
	get(events+"/"+second, player, http.StatusNotFound)

	t.Log("Formal owned WSS delivered an authorized event, denied expired discovery and sends, fenced an actual delayed Valkey frame while stale rows remained, and kept World live on the same connection")
}

func newOwnedLateEventPublisher(t *testing.T, broker ownedBrokerLaunch) *upstream.Node {
	t.Helper()
	trust := x509.NewCertPool()
	if !trust.AppendCertsFromPEM([]byte(broker.ca)) {
		t.Fatal("could not select the owned broker CA")
	}
	profile, err := valkey.NewProtectedLoopbackStatic(valkey.Config{
		Mode: valkey.Standalone, Endpoints: []string{broker.endpoint}, Namespace: "protected-world-command",
		TLS:            &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: trust},
		ConnectTimeout: time.Second, IOTimeout: time.Second,
	}, "default", broker.password)
	if err != nil {
		t.Fatal("invalid owned broker probe profile", err)
	}
	node, err := upstream.New(upstream.Config{})
	if err != nil {
		t.Fatal(err)
	}
	release, err := profile.Attach(node)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = node.Shutdown(ctx)
		release()
	})
	if err := node.Run(); err != nil {
		t.Fatal(err)
	}
	return node
}

func seedTimedOutsider(t *testing.T, ctx context.Context, db *dynamodb.Client, authority, directory string, anchor identity.ProtectedActor, login *emulatorAccessToken) {
	t.Helper()
	a := anchor
	a.Account, _ = identity.ParseUserID("timed-outsider-account")
	a.Character, _ = message.ParseID("timed-outsider-character")
	expires := protectedInt(time.Now().Add(time.Minute).UnixNano())
	active := &types.AttributeValueMemberBOOL{Value: true}
	key := protectedBindingKey(a.Tenant, a.Account)
	row := protectedActorItem(a)
	row["pk"], row["sk"], row["schema"], row["active"], row["valid_ns"] = key["pk"], key["sk"], str(bindingSchema), active, expires
	sub := identity.IssuerSubject{Issuer: login.identity.Issuer, Subject: login.identity.Subject}
	dir := cognitoBindingKey(sub)
	dir["schema"], dir["issuer"], dir["subject"] = str(cognitoBindingSchema), str(sub.Issuer), str(sub.Subject)
	dir["tenant"], dir["account"], dir["active"], dir["valid_ns"] = str(a.Tenant.String()), str(a.Account.String()), active, expires
	for table, item := range map[string]map[string]types.AttributeValue{authority: row, directory: dir} {
		if _, err := db.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: item}); err != nil {
			t.Fatal("could not set independent player identity", err)
		}
	}
}
