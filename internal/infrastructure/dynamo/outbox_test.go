package dynamo

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type fakeClient struct {
	mu        sync.Mutex
	rows      map[[2]string]map[string]types.AttributeValue
	tx        *dynamodb.TransactWriteItemsInput
	get       *dynamodb.GetItemInput
	writeErr  error
	readErr   error
	loseReply bool
	onWrite   func()
	writes    int
	reads     int
}

func checkBudget(ctx context.Context, options ...func(*dynamodb.Options)) {
	var opts dynamodb.Options
	for _, set := range options {
		set(&opts)
	}
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) > requestBudget || opts.RetryMaxAttempts != 1 {
		panic("request lacks bounded timeout/retry settings")
	}
}

func keyOf(row map[string]types.AttributeValue) [2]string {
	return [2]string{getString(row, "pk"), getString(row, "sk")}
}

func (f *fakeClient) TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	checkBudget(ctx, opts...)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.writes++
	f.tx = in
	if f.onWrite != nil {
		f.onWrite()
	}
	if f.writeErr != nil {
		return nil, f.writeErr
	}
	for _, tx := range in.TransactItems {
		if f.rows[keyOf(tx.Put.Item)] != nil {
			return nil, canceled("ConditionalCheckFailed")
		}
	}
	for _, tx := range in.TransactItems {
		f.rows[keyOf(tx.Put.Item)] = tx.Put.Item
	}
	if f.loseReply {
		return nil, io.ErrUnexpectedEOF
	}
	return &dynamodb.TransactWriteItemsOutput{}, nil
}

func (f *fakeClient) GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	checkBudget(ctx, opts...)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	f.get = in
	if f.readErr != nil {
		return nil, f.readErr
	}
	return &dynamodb.GetItemOutput{Item: f.rows[keyOf(in.Key)]}, nil
}

func canceled(code string) error {
	return &types.TransactionCanceledException{CancellationReasons: []types.CancellationReason{{}, {Code: &code}}}
}

func fixture(t *testing.T) (*Repository, *fakeClient) {
	t.Helper()
	f := &fakeClient{rows: make(map[[2]string]map[string]types.AttributeValue)}
	r, err := NewRepository(f, "NexVox_Test")
	if err != nil {
		t.Fatal(err)
	}
	return r, f
}

func topicRoute(t *testing.T, tenant, world, topic string) channel.WorldChannelKey {
	t.Helper()
	a, _ := channel.ParseTenantID(tenant)
	b, _ := channel.ParseWorldID(world)
	c, _ := channel.ParseChannelID(topic)
	r, err := channel.NewWorldChannelKey(a, b, c)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func msg(t *testing.T, id, body string, seconds int) message.Envelope {
	t.Helper()
	key, err := message.ParseID(id)
	if err != nil {
		t.Fatal(err)
	}
	e, err := message.NewEnvelope(key, body, time.Date(2026, 12, 11, 0, 0, seconds, 123, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func expect(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestAppendTransactionContractAndReplay(t *testing.T) {
	r, f := fixture(t)
	route := topicRoute(t, "tenant-a", "world-ab", "c")
	original := msg(t, "m1", "payload", 0)
	ctx := t.Context()
	result, err := r.Append(ctx, route, "actor", "idem", original)
	if err != nil || result != (Receipt{Route: route, Envelope: original}) {
		t.Fatalf("result = %+v, %v", result, err)
	}
	input := f.tx
	if f.reads != 0 || len(input.TransactItems) != 3 || len(*input.ClientRequestToken) != 32 {
		t.Fatal("successful transaction must use three writes, a token and no read")
	}
	seen := map[[2]string]bool{}
	for i, kind := range []string{messageSK, outboxSK, receiptSK} {
		tx := input.TransactItems[i]
		key := keyOf(tx.Put.Item)
		if tx.Put == nil || *tx.Put.TableName != "NexVox_Test" || key[1] != kind || seen[key] ||
			!strings.HasPrefix(key[0], "TENANT#tenant-a#") ||
			*tx.Put.ConditionExpression != "attribute_not_exists(#pk)" || tx.Put.ExpressionAttributeNames["#pk"] != "pk" ||
			getString(tx.Put.Item, "schema") != schemaVersion || getString(tx.Put.Item, "message_id") != "m1" {
			t.Fatalf("invalid transaction item for %s", kind)
		}
		seen[key] = true
	}
	if getString(input.TransactItems[0].Put.Item, "body") != "payload" ||
		getString(input.TransactItems[1].Put.Item, "state") != "pending" ||
		getString(input.TransactItems[2].Put.Item, "body") != "" {
		t.Fatal("incorrect message body, outbox state, or duplicated receipt body")
	}

	replay, err := r.Append(ctx, route, "actor", "idem", msg(t, "m2", "payload", 2))
	if err != nil || replay != result || f.reads != 1 || f.get.ConsistentRead == nil || !*f.get.ConsistentRead ||
		keyOf(f.get.Key) != keyOf(input.TransactItems[2].Put.Item) || len(f.rows) != 3 {
		t.Fatalf("replay = %+v, %v, reads = %d, rows = %d", replay, err, f.reads, len(f.rows))
	}
	if *f.tx.ClientRequestToken == *input.ClientRequestToken {
		t.Fatal("changed wire payload reused SDK token")
	}
	result, err = r.Append(ctx, route, "actor", "idem", original)
	expect(t, err, nil)
	if *f.tx.ClientRequestToken != *input.ClientRequestToken {
		t.Fatal("same wire payload changed SDK token")
	}

	for _, change := range []struct {
		route channel.WorldChannelKey
		e     message.Envelope
	}{
		{route, msg(t, "m3", "different", 0)},
		{topicRoute(t, "tenant-a", "world-a", "bc"), original},
	} {
		_, err = r.Append(ctx, change.route, "actor", "idem", change.e)
		expect(t, err, ErrConflict)
	}
	_, err = r.Append(ctx, route, "actor", "new-idem", original)
	expect(t, err, ErrConflict)
	if len(f.rows) != 3 {
		t.Fatal("partial records visible after conditional rejection")
	}
	_, err = r.Append(ctx, topicRoute(t, "tenant-b", "world-ab", "c"), "actor", "idem", original)
	expect(t, err, nil)
	_, err = r.Append(ctx, route, "other-actor", "idem", msg(t, "m4", "payload", 0))
	expect(t, err, nil)
	if len(f.rows) != 9 {
		t.Fatalf("tenant or actor namespace collided: rows=%d", len(f.rows))
	}
}

func TestReconciliationAndErrors(t *testing.T) {
	route := topicRoute(t, "tenant-a", "world-a", "channel")
	e := msg(t, "m", "payload", 0)
	t.Run("lost response after commit", func(t *testing.T) {
		r, f := fixture(t)
		f.loseReply = true
		got, err := r.Append(t.Context(), route, "actor", "idem", e)
		if err != nil || got.Envelope != e || f.reads != 1 || f.writes != 1 {
			t.Fatalf("did not reconcile committed transaction: %+v, %v", got, err)
		}
	})
	t.Run("cancel during ambiguous transaction", func(t *testing.T) {
		r, f := fixture(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		f.onWrite, f.writeErr = cancel, io.ErrUnexpectedEOF
		_, err := r.Append(ctx, route, "actor", "idem", e)
		expect(t, err, ErrUnknown)
		expect(t, err, context.Canceled)
		if f.reads != 0 {
			t.Fatal("sent a read after cancellation")
		}
	})
	for _, tc := range []struct {
		name                 string
		write, read, wantErr error
	}{
		{"ambiguous without receipt", io.ErrUnexpectedEOF, nil, ErrUnknown},
		{"contention", canceled("TransactionConflict"), nil, ErrDeferred},
		{"throughput", canceled("ProvisionedThroughputExceeded"), nil, ErrDeferred},
		{"unknown cancellation reason", canceled("reason"), nil, ErrUnknown},
		{"read failed", canceled("ConditionalCheckFailed"), errors.New("private-data"), ErrUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, f := fixture(t)
			f.writeErr, f.readErr = tc.write, tc.read
			_, err := r.Append(t.Context(), route, "actor", "idem", e)
			expect(t, err, tc.wantErr)
			if strings.Contains(err.Error(), "private-data") || f.writes != 1 || f.reads != 1 || len(f.rows) != 0 {
				t.Fatal("provider error leaked, operation retried, or partial write occurred")
			}
		})
	}
}

func TestMalformedReceiptFailsClosed(t *testing.T) {
	for _, field := range []string{"pk", "sk", "schema", "tenant", "world", "channel", "message_id", "accepted_at", "intent", "body_hash"} {
		t.Run(field, func(t *testing.T) {
			r, f := fixture(t)
			route := topicRoute(t, "tenant", "world", "channel")
			e := msg(t, "m", "body", 0)
			_, err := r.Append(t.Context(), route, "actor", "idem", e)
			expect(t, err, nil)
			f.rows[keyOf(f.tx.TransactItems[2].Put.Item)][field] = str("?")
			_, err = r.Append(t.Context(), route, "actor", "idem", e)
			expect(t, err, ErrCorrupt)
		})
	}
}

func TestValidationBeforeProviderCalls(t *testing.T) {
	r, f := fixture(t)
	for _, table := range []string{"", "ab", "arn:aws:test", strings.Repeat("x", 256), "nexvox/test"} {
		_, err := NewRepository(f, table)
		expect(t, err, ErrInvalid)
	}
	_, err := NewRepository(nil, "test")
	expect(t, err, ErrInvalid)
	rte := topicRoute(t, "tenant", "world", "topic")
	e := msg(t, "m", "body", 0)
	for _, tc := range []struct {
		route     channel.WorldChannelKey
		actor, id string
		msg       message.Envelope
	}{
		{channel.WorldChannelKey{}, "actor", "idem", e},
		{rte, "bad actor", "idem", e},
		{rte, "actor", "", e},
		{rte, "actor", "idem", message.Envelope{}},
		{rte, "actor", "idem", msg(t, "m", strings.Repeat("x", maxBodyBytes+1), 0)},
		{rte, "actor", "idem", msg(t, "m", string([]byte{0xff}), 0)},
	} {
		_, err = r.Append(t.Context(), tc.route, tc.actor, tc.id, tc.msg)
		expect(t, err, ErrInvalid)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = r.Append(ctx, rte, "actor", "idem", e)
	expect(t, err, context.Canceled)
	if f.writes != 0 || f.reads != 0 {
		t.Fatal("invalid input reached provider")
	}
}

func TestConcurrentIdenticalLogicalWrites(t *testing.T) {
	const count = 20
	r, f := fixture(t)
	route := topicRoute(t, "tenant", "world", "channel")
	ch := make(chan Receipt, count)
	var wg sync.WaitGroup
	for i := range count {
		e := msg(t, string(rune('A'+i)), "body", i)
		wg.Go(func() {
			rec, err := r.Append(t.Context(), route, "actor", "idem", e)
			if err != nil {
				t.Error(err)
			}
			ch <- rec
		})
	}
	wg.Wait()
	close(ch)
	committed := <-ch
	for rec := range ch {
		if rec != committed {
			t.Fatal("concurrent replay returned a different receipt")
		}
	}
	if len(f.rows) != 3 || f.reads != count-1 {
		t.Fatalf("rows = %d, reconciliations = %d", len(f.rows), f.reads)
	}
}
