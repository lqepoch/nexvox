package localchat

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/infrastructure/dynamo"
	"github.com/lqepoch/nexvox/internal/service/authorization"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

// This test owns the failure seam around a real official-emulator response.
// 此测试在真实官方模拟器响应外部控制故障夹具。
type durableAcceptWitness struct {
	*dynamodb.Client
	dropWrite atomic.Bool
	dropRead  atomic.Bool
	reads     atomic.Int32
	strong    atomic.Int32
	dropped   atomic.Int32
	mu        sync.Mutex
	writes    [][]types.TransactWriteItem
}

func (w *durableAcceptWitness) TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	w.mu.Lock()
	w.writes = append(w.writes, slices.Clone(in.TransactItems))
	w.mu.Unlock()
	out, err := w.Client.TransactWriteItems(ctx, in, opts...)
	if err == nil && w.dropWrite.Swap(false) {
		w.dropped.Add(1)
		return nil, errors.New("fixture suppressed the genuine emulator success response")
	}
	return out, err
}

func (w *durableAcceptWitness) GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	w.reads.Add(1)
	if aws.ToBool(in.ConsistentRead) {
		w.strong.Add(1)
	}
	if w.dropRead.Swap(false) {
		return nil, errors.New("fixture made receipt confirmation unavailable")
	}
	return w.Client.GetItem(ctx, in, opts...)
}

func (w *durableAcceptWitness) requests() [][]types.TransactWriteItem {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.writes)
}

func TestDynamoDBLocalAuthorizedSendAcceptance(t *testing.T) {
	if os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("run the checksum-pinned official DynamoDB Local fixture")
	}
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	ctx, cancel := context.WithTimeout(t.Context(), 16*time.Second)
	defer cancel()
	table := localfixture.Table(t, ctx, client)
	witness := &durableAcceptWitness{Client: client}
	repo, err := dynamo.NewRepositoryWithLayout(witness, table, dynamo.OutboxLayoutV2)
	if err != nil {
		t.Fatal(err)
	}
	appender, err := dynamo.NewSendAppender(repo)
	if err != nil {
		t.Fatal(err)
	}
	scope := channelFor(t, "durable-acceptance-fixture")
	actor := send.VerifiedActor{Tenant: scope.Tenant(), Subject: "authorized-actor"}
	var allowed atomic.Bool
	cfg := baseConfig(scope.Tenant())
	policy := checkPolicy{check: func(_ context.Context, got send.VerifiedActor, route channel.WorldChannelKey, action authorization.Action) error {
		if allowed.Load() && got == actor && route == scope && action == authorization.Publish {
			return nil
		}
		return send.ErrDenied
	}}
	cfg.Send.Timeout = 2 * time.Second
	core, err := send.New(policy, appender, cfg.Send)
	if err != nil {
		t.Fatal(err)
	}
	auth := verifier{tenant: scope.Tenant(), verify: func(_ context.Context, token string) (Identity, error) {
		if token != "synthetic-durable-token" {
			return Identity{}, send.ErrDenied
		}
		return Identity{Actor: actor, ExpiresAt: time.Now().Add(time.Minute)}, nil
	}}
	handler, err := httpapi.NewSendHandler(auth, restSender{service: core}, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle(httpapi.SendMessagePath, handler)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	server.Client().Timeout = 4 * time.Second

	call := func(t *testing.T, key, body string, status int) response {
		t.Helper()
		got, result := post(t, server.Client(), strings.TrimPrefix(server.URL, "http://"), scope, "synthetic-durable-token", key, body)
		if got != status {
			t.Fatalf("HTTP status = %d, want %d", got, status)
		}
		if status == http.StatusAccepted {
			if result.MessageID == "" || !slices.Equal(result.Milestones, []string{"DELIVERY_MILESTONE_ACCEPTED"}) {
				t.Fatal("v1 advertised unwitnessed delivery state or no ID")
			}
		} else if result.MessageID != "" || len(result.Milestones) != 0 {
			t.Fatal("failed request disclosed an accepted receipt")
		}
		return result
	}

	call(t, "denied-key", "synthetic body", http.StatusForbidden)
	if len(witness.requests()) != 0 || witness.reads.Load() != 0 {
		t.Fatal("policy denial reached DynamoDB")
	}
	allowed.Store(true)
	witness.dropWrite.Store(true)
	first := call(t, "stable-key", "synthetic body", http.StatusAccepted)
	replay := call(t, "stable-key", "synthetic body", http.StatusAccepted)
	if first.MessageID != replay.MessageID {
		t.Fatal("exact replay did not preserve the confirmed ID")
	}
	call(t, "stable-key", "changed synthetic body", http.StatusConflict)

	allowed.Store(false)
	call(t, "stable-key", "synthetic body", http.StatusForbidden)
	if len(witness.requests()) != 3 || witness.reads.Load() != 3 {
		t.Fatal("denied replay reached the transaction or receipt")
	}
	allowed.Store(true)
	witness.dropWrite.Store(true)
	witness.dropRead.Store(true)
	call(t, "second-key", "another synthetic body", http.StatusServiceUnavailable)
	recovered := call(t, "second-key", "another synthetic body", http.StatusAccepted)

	requests := witness.requests()
	if len(requests) != 5 || witness.reads.Load() != 5 || witness.strong.Load() != 5 || witness.dropped.Load() != 2 {
		t.Fatal("unexpected transaction/reconciliation activity")
	}
	readRow := func(t *testing.T, item types.TransactWriteItem) map[string]types.AttributeValue {
		t.Helper()
		if item.Put == nil || item.Put.Item["pk"] == nil || item.Put.Item["sk"] == nil {
			t.Fatal("missing exact transaction row key")
		}
		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{"pk": item.Put.Item["pk"], "sk": item.Put.Item["sk"]}})
		if err != nil {
			t.Fatal(err)
		}
		return out.Item
	}
	for i, rows := range requests {
		if len(rows) != 3 {
			t.Fatal("append must attempt exactly message, outbox and receipt in one write")
		}
		wantID := first.MessageID
		if i >= 3 {
			wantID = recovered.MessageID
		}
		if got := rowText(readRow(t, rows[2]), "message_id"); got != wantID {
			t.Fatal("authoritative receipt ID did not match HTTP acceptance")
		}
		for _, leg := range rows[:2] {
			row := readRow(t, leg)
			if i == 0 || i == 3 {
				if rowText(row, "message_id") != wantID {
					t.Fatal("expected exact committed message and outbox rows")
				}
			} else if len(row) != 0 {
				t.Fatal("replay or changed-payload conflict wrote partial state")
			}
		}
	}
	t.Log("official local DynamoDB confirms REST acceptance, exact replay, conflict, and unavailable receipt handling")
}

func rowText(row map[string]types.AttributeValue, key string) string {
	v, _ := row[key].(*types.AttributeValueMemberS)
	if v == nil {
		return ""
	}
	return v.Value
}
