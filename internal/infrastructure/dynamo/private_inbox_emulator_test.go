package dynamo

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func verifyFormalPrivateInbox(t *testing.T, ctx context.Context, db *dynamodb.Client, authority, messages string, actor identity.ProtectedActor, ca []byte, address string, post func(string, string, string, string, int) map[string]any, sender *emulatorAccessToken, recipient, another func() *emulatorAccessToken) {
	t.Helper()
	exchange := func(login *emulatorAccessToken, character string) string {
		t.Helper()
		response := post(httpapi.PrivateExchangePath, login.token, "", `{"characterId":"`+character+`"}`, http.StatusCreated)
		token, _ := response["sessionToken"].(string)
		if token == "" {
			t.Fatal("missing anchored player credential")
		}
		return token
	}
	a := exchange(sender, "command-character")
	send := func(peer, retry, body string) string {
		t.Helper()
		resp := post(httpapi.PrivateSendPath, a, "", `{"peer":"`+peer+`","retryKey":"`+retry+`","body":"`+body+`"}`, http.StatusOK)
		id, _ := resp["messageId"].(string)
		if id == "" {
			t.Fatal("missing accepted message ID")
		}
		return id
	}
	first := send("receiver-ref", "inbox-retry-1", "offline greeting")
	second := send("other-ref", "inbox-retry-2", "separate conversation")
	if first == second || send("receiver-ref", "inbox-retry-1", "offline greeting") != first {
		t.Fatal("different sends were conflated or a retry changed identity")
	}
	lookup := func(token string, n int, cursor string) ([]httpapi.PrivateInboxConversation, string) {
		t.Helper()
		in, _ := json.Marshal(map[string]any{"limit": n, "after": cursor})
		obj := post(httpapi.PrivateInboxPath, token, "", string(in), http.StatusOK)
		body, _ := json.Marshal(obj)
		var page httpapi.PrivateInboxResponse
		if json.Unmarshal(body, &page) != nil || page.IndexedSince.IsZero() || page.Conversations == nil {
			t.Fatal("invalid inbox response or missing bounded coverage")
		}
		return page.Conversations, page.Next
	}
	newest, cursor := lookup(a, 1, "")
	older, more := lookup(a, 1, cursor)
	if len(newest) != 1 || len(older) != 1 || cursor == "" || more != "" ||
		newest[0].Preview != "separate conversation" || older[0].Preview != "offline greeting" ||
		newest[0].Unread || older[0].Unread || newest[0].ID == older[0].ID {
		t.Fatal("outgoing inbox ordering, pagination or unread state was incorrect")
	}
	r := recipient()
	b, otherDevice := exchange(r, "receiver-character"), exchange(r, "receiver-character")
	if b == otherDevice {
		t.Fatal("expected two distinct sessions for the same account")
	}
	post(httpapi.PrivateInboxPath, b, "", `{"limit":1,"after":"`+cursor+`"}`, http.StatusNotFound)
	before, _ := lookup(b, 6, "")
	if len(before) != 1 || before[0].ID != older[0].ID || !before[0].Unread {
		t.Fatal("offline recipient did not see exactly the expected unread conversation")
	}
	history := post(httpapi.PrivateHistoryPath, b, "", `{"conversationId":"`+before[0].ID+`","limit":1}`, http.StatusOK)
	data, _ := json.Marshal(history["messages"])
	var rows []httpapi.PrivateInboxMessage
	if json.Unmarshal(data, &rows) != nil || len(rows) != 1 || rows[0].ID != first || rows[0].Ordinal != "1" || rows[0].Body != "offline greeting" {
		t.Fatal("history did not resolve the exact original offline message")
	}
	if entry := os.Getenv("NEXVOX_PRIVATE_INBOX_SDK_ENTRY"); entry != "" {
		runFormalSDK(t, ctx, entry, os.Getenv("NEXVOX_PRIVATE_INBOX_SDK_NODE"), ca, map[string]string{
			"origin": "https://" + address, "bearer": b, "conversation": before[0].ID, "message": first,
		}, "The real TypeScript SDK opened an offline conversation and advanced its read marker")
	} else {
		post(httpapi.PrivateReadPath, b, "", `{"conversationId":"`+before[0].ID+`","messageId":"`+first+`","ordinal":"1"}`, http.StatusOK)
	}
	after, _ := lookup(otherDevice, 6, "")
	if len(after) != 1 || after[0].Unread || after[0].ID != before[0].ID {
		t.Fatal("read state was not shared with the second device")
	}
	outsider := exchange(another(), "other-character")
	post(httpapi.PrivateHistoryPath, outsider, "", `{"conversationId":"`+before[0].ID+`","limit":1}`, http.StatusNotFound)
	post(httpapi.PrivateReadPath, outsider, "", `{"conversationId":"`+before[0].ID+`","messageId":"`+first+`","ordinal":"1"}`, http.StatusNotFound)
	blockOwner, _ := channel.NewPrivateParticipant(actor.Tenant, "command-receiver")
	blockPeer, _ := channel.NewPrivateParticipant(actor.Tenant, actor.Account.String())
	updateBlock := func(from, to uint64, blocked bool) {
		t.Helper()
		_, err := db.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: &authority, Key: privateBlockKey(blockOwner, blockPeer),
			ConditionExpression:      aws.String("#revision = :from"),
			UpdateExpression:         aws.String("SET #revision = :to, blocked = :blocked"),
			ExpressionAttributeNames: map[string]string{"#revision": "revision"},
			ExpressionAttributeValues: map[string]types.AttributeValue{
				":from": protectedUint(from), ":to": protectedUint(to), ":blocked": &types.AttributeValueMemberBOOL{Value: blocked},
			},
		})
		if err != nil {
			t.Fatal("could not advance the owned block fixture", err)
		}
	}
	assertConcealed := func() {
		t.Helper()
		if found, _ := lookup(otherDevice, 6, ""); len(found) != 0 {
			t.Fatal("the inbox revealed a candidate from an older visibility epoch")
		}
		post(httpapi.PrivateHistoryPath, otherDevice, "", `{"conversationId":"`+before[0].ID+`","limit":1}`, http.StatusNotFound)
		post(httpapi.PrivateReadPath, otherDevice, "", `{"conversationId":"`+before[0].ID+`","messageId":"`+first+`","ordinal":"1"}`, http.StatusNotFound)
	}
	updateBlock(1, 2, true)
	assertConcealed()
	post(httpapi.PrivateSendPath, a, "", `{"peer":"receiver-ref","retryKey":"blocked-try","body":"not accepted"}`, http.StatusNotFound)
	updateBlock(2, 3, false)
	assertConcealed()
	fresh := send("receiver-ref", "inbox-retry-fresh", "new visibility")
	visible, _ := lookup(otherDevice, 6, "")
	if len(visible) != 1 || visible[0].Preview != "new visibility" || !visible[0].Unread || visible[0].ID != before[0].ID {
		t.Fatal("new visibility did not get an independent unread decision")
	}
	body := post(httpapi.PrivateHistoryPath, otherDevice, "", `{"conversationId":"`+visible[0].ID+`","limit":8}`, http.StatusOK)
	raw, _ := json.Marshal(body["messages"])
	rows = nil
	if json.Unmarshal(raw, &rows) != nil || len(rows) != 1 || rows[0].ID != fresh || rows[0].Ordinal != "2" {
		t.Fatal("new visibility did not resolve the new accepted record")
	}

	_, err := db.UpdateTable(ctx, &dynamodb.UpdateTableInput{
		TableName:                   &messages,
		GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{{Delete: &types.DeleteGlobalSecondaryIndexAction{IndexName: aws.String(PrivateInboxIndex)}}},
	})
	if err != nil {
		t.Fatal("could not make the disposable candidate index unavailable", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		out, err := db.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: &messages})
		if err != nil || out == nil || out.Table == nil {
			t.Fatal("could not observe candidate index removal", err)
		}
		if len(out.Table.GlobalSecondaryIndexes) == 0 {
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatal("candidate index removal did not complete")
		}
		time.Sleep(20 * time.Millisecond)
	}
	post(httpapi.PrivateInboxPath, otherDevice, "", `{"limit":6}`, http.StatusServiceUnavailable)
	post(httpapi.PrivateHistoryPath, otherDevice, "", `{"conversationId":"`+visible[0].ID+`","limit":8}`, http.StatusOK)
	t.Log("A missing inbox index was not reported as an empty inbox and did not break exact current history")

	t.Log("Formal private inbox verified two ordered durable conversations, offline unread, two-device read state and foreign-account concealment")
}
