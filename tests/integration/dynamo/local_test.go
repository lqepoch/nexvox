package dynamo_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/dynamo"
	"github.com/lqepoch/nexvox/internal/observability/logging"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

func assertError(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("got error %v, want %v", got, want)
	}
}

func accountRoute(t *testing.T, tenant string) channel.WorldChannelKey {
	t.Helper()
	tenantID, err := channel.ParseTenantID(tenant)
	assertError(t, err, nil)
	world, err := channel.ParseWorldID("proof-world")
	assertError(t, err, nil)
	room, err := channel.ParseChannelID("proof-room")
	assertError(t, err, nil)
	route, err := channel.NewWorldChannelKey(tenantID, world, room)
	assertError(t, err, nil)
	return route
}

func envelope(t *testing.T, id, body string, now time.Time) message.Envelope {
	t.Helper()
	key, err := message.ParseID(id)
	assertError(t, err, nil)
	e, err := message.NewEnvelope(key, body, now)
	assertError(t, err, nil)
	return e
}

func rowAt(t *testing.T, ctx context.Context, client *dynamodb.Client, table string, route channel.WorldChannelKey, id message.ID, kind string) map[string]types.AttributeValue {
	t.Helper()
	out, err := client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &table, ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberS{Value: "TENANT#" + route.Tenant().String() + "#MESSAGE#" + id.String()},
			"sk": &types.AttributeValueMemberS{Value: kind},
		},
	})
	assertError(t, err, nil)
	return out.Item
}

func rowString(row map[string]types.AttributeValue, key string) string {
	typed, ok := row[key].(*types.AttributeValueMemberS)
	if !ok || typed == nil {
		return ""
	}
	return typed.Value
}

func assertAppendDiagnosticFrames(t *testing.T, output []byte) {
	t.Helper()
	lines := bytes.Split(output, []byte{'\n'})
	if len(lines) != 4 || len(lines[3]) != 0 {
		t.Fatal("want exactly three diagnostic NDJSON frames")
	}
	for i, want := range [][3]string{
		{"work_completed", "info", ""},
		{"work_completed", "info", ""},
		{"request_rejected", "warning", "conflict"},
	} {
		line := lines[i]
		var fields map[string]string
		if err := json.Unmarshal(line, &fields); err != nil || len(line)+1 > logging.MaxRecordBytes {
			t.Fatalf("invalid diagnostic frame %d", i)
		}
		at, err := time.Parse(time.RFC3339Nano, fields["time"])
		n := 4
		if want[2] != "" {
			n++
		}
		if err != nil || at.Location() != time.UTC || len(fields) != n ||
			fields["component"] != "storage" || fields["event"] != want[0] ||
			fields["severity"] != want[1] || fields["reason"] != want[2] {
			t.Fatalf("unexpected allowlisted diagnostic fields at frame %d", i)
		}
	}
	t.Log("diagnostics verified over real local append: two confirmed outcomes, one definite conflict, fixed fields only")
}

func TestDynamoDBLocalTransactionAndLeases(t *testing.T) {
	if os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("opt-in: run tests/integration/dynamo/verify.sh with the pinned AWS archive")
	}
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	assertError(t, err, nil)
	t.Cleanup(closeTransport)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	table := localfixture.Table(t, ctx, client)
	var diagnosticOutput bytes.Buffer
	logger, err := logging.New(logging.Config{Level: logging.Full}, &diagnosticOutput)
	assertError(t, err, nil)
	pump, err := logging.NewPump(logger, 4)
	assertError(t, err, nil)
	t.Cleanup(func() {
		shutdown, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := pump.Shutdown(shutdown); err != nil {
			t.Error(err)
		}
	})
	sender, err := dynamo.NewRepositoryWithDiagnostics(client, table, dynamo.OutboxLayoutV1, pump)
	assertError(t, err, nil)
	primary, foreign := accountRoute(t, "proof-a"), accountRoute(t, "proof-b")
	at := time.Date(2026, 12, 11, 6, 0, 0, 123, time.UTC)
	first := envelope(t, "m-first", "synthetic message", at)
	reissued := envelope(t, "m-unused", first.Body(), at.Add(time.Second))
	committed, err := sender.Append(ctx, primary, "actor", "idem", first)
	assertError(t, err, nil)
	replay, err := sender.Append(ctx, primary, "actor", "idem", reissued)
	assertError(t, err, nil)
	if replay != committed || committed.Envelope != first {
		t.Fatal("logical replay changed the committed envelope")
	}
	conflicting := envelope(t, "m-conflict", "different", at)
	_, err = sender.Append(ctx, primary, "actor", "idem", conflicting)
	assertError(t, err, dynamo.ErrConflict)
	assertError(t, pump.Shutdown(ctx), nil)
	assertAppendDiagnosticFrames(t, diagnosticOutput.Bytes())
	if got := pump.Stats(); got != (logging.PumpStats{}) {
		t.Fatalf("unexpected diagnostic drops: %#v", got)
	}
	for _, noncommitted := range []message.Envelope{reissued, conflicting} {
		if len(rowAt(t, ctx, client, table, primary, noncommitted.ID(), "MESSAGE")) != 0 ||
			len(rowAt(t, ctx, client, table, primary, noncommitted.ID(), "OUTBOX")) != 0 {
			t.Fatal("replay or conflict partially wrote an outbox/message row")
		}
	}
	if rowString(rowAt(t, ctx, client, table, primary, first.ID(), "MESSAGE"), "body") != first.Body() ||
		rowString(rowAt(t, ctx, client, table, primary, first.ID(), "OUTBOX"), "state") != "pending" {
		t.Fatal("conditional transaction did not preserve message/outbox atomicity")
	}
	t.Log("official DynamoDB Local transaction, stable replay and conflict with no partial writes verified")

	var clock atomic.Int64
	clock.Store(at.UnixNano())
	utcNow := func() time.Time { return time.Unix(0, clock.Load()) }
	workerA, err := dynamo.NewLeaseRepository(client, table, utcNow)
	assertError(t, err, nil)
	workerB, err := dynamo.NewLeaseRepository(client, table, utcNow)
	assertError(t, err, nil)
	_, err = workerA.Claim(ctx, foreign.Tenant(), first.ID(), "same-owner", 10*time.Second)
	assertError(t, err, dynamo.ErrNotClaimable)
	if len(rowAt(t, ctx, client, table, foreign, first.ID(), "OUTBOX")) != 0 {
		t.Fatal("cross-tenant attempt created an outbox row")
	}

	type attempt struct {
		worker *dynamo.LeaseRepository
		lease  dynamo.Lease
		err    error
	}
	const contenders = 12
	var contendersWG sync.WaitGroup
	results := make(chan attempt, contenders)
	for i := range contenders {
		contendersWG.Go(func() {
			worker := workerA
			if i%2 == 0 {
				worker = workerB
			}
			lease, err := worker.Claim(ctx, primary.Tenant(), first.ID(), "same-owner", 10*time.Second)
			results <- attempt{worker, lease, err}
		})
	}
	contendersWG.Wait()
	close(results)
	var winner attempt
	for a := range results {
		if a.err == nil {
			if winner.worker != nil {
				t.Fatal("real emulator admitted multiple competing leases")
			}
			winner = a
		} else {
			assertError(t, a.err, dynamo.ErrNotClaimable)
		}
	}
	if winner.worker == nil || winner.lease.Generation() != 1 || winner.lease.Route() != primary ||
		winner.lease.MessageID() != first.ID() {
		t.Fatal("did not claim a single authentic outbox lease")
	}

	assertError(t, winner.worker.Retry(ctx, winner.lease, time.Second), nil)
	clock.Add(int64(time.Second) - 1)
	_, err = winner.worker.Claim(ctx, primary.Tenant(), first.ID(), "same-owner", 10*time.Second)
	assertError(t, err, dynamo.ErrNotClaimable)
	clock.Add(1)
	reclaim, err := winner.worker.Claim(ctx, primary.Tenant(), first.ID(), "same-owner", 10*time.Second)
	assertError(t, err, nil)
	if reclaim.Generation() != 2 {
		t.Fatal("retry did not advance generation")
	}
	assertError(t, winner.worker.Acknowledge(ctx, winner.lease), dynamo.ErrLeaseLost)
	assertError(t, winner.worker.Retry(ctx, winner.lease, time.Second), dynamo.ErrLeaseLost)
	settled := make(chan error, 2)
	var settleWG sync.WaitGroup
	for range 2 {
		settleWG.Go(func() { settled <- winner.worker.Acknowledge(ctx, reclaim) })
	}
	settleWG.Wait()
	close(settled)
	var acknowledgments int
	for err := range settled {
		if err == nil {
			acknowledgments++
		} else {
			assertError(t, err, dynamo.ErrLeaseLost)
		}
	}
	if acknowledgments != 1 || rowString(rowAt(t, ctx, client, table, primary, first.ID(), "OUTBOX"), "state") != "published" ||
		rowString(rowAt(t, ctx, client, table, primary, first.ID(), "MESSAGE"), "body") != first.Body() {
		t.Fatal("acknowledgment was not fenced or altered the message")
	}
	t.Log("official DynamoDB Local exclusive claims, due retry, stale generation, one acknowledgment and tenant fencing verified")

	exhaust := envelope(t, "m-exhaust", "synthetic final crash", at)
	_, err = sender.Append(ctx, primary, "actor", "idem-exhaust", exhaust)
	assertError(t, err, nil)
	const attemptLimit = 8
	for generation := int64(1); generation <= attemptLimit; generation++ {
		lease, err := workerA.Claim(ctx, primary.Tenant(), exhaust.ID(), "worker", time.Second)
		assertError(t, err, nil)
		if lease.Generation() != generation {
			t.Fatalf("crash retry generation = %d, want %d", lease.Generation(), generation)
		}
		if generation == attemptLimit {
			assertError(t, workerA.ExhaustExpired(ctx, primary.Tenant(), exhaust.ID()), dynamo.ErrNotClaimable)
		}
		clock.Store(lease.ExpiresAt().UnixNano())
	}
	_, err = workerB.Claim(ctx, primary.Tenant(), exhaust.ID(), "worker", time.Second)
	assertError(t, err, dynamo.ErrNotClaimable)
	assertError(t, workerB.ExhaustExpired(ctx, primary.Tenant(), exhaust.ID()), nil)
	if rowString(rowAt(t, ctx, client, table, primary, exhaust.ID(), "OUTBOX"), "state") != "exhausted" {
		t.Fatal("expired final-attempt record was not exhausted")
	}
	t.Log("official DynamoDB Local eighth-attempt crash exhaustion verified")
}
