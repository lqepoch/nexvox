package dynamo

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

const hiddenSuccessor = "100000000000000000000000000000000000000"

type hiddenShardWrite struct{ *dynamodb.Client }

func (c hiddenShardWrite) PutItem(ctx context.Context, in *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	out, err := c.Client.PutItem(ctx, in, opts...)
	if err == nil && getString(in.Item, "sequence") == hiddenSuccessor {
		return nil, errors.New("owned fixture hid the acknowledged write")
	}
	return out, err
}

func TestAWSEmulatorProtectedShardLeaseHandoff(t *testing.T) {
	if os.Getenv(localfixture.AWSEmulatorDirEnv) == "" || os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires the owned AWS Emulator integration runner")
	}
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	table := localfixture.Table(t, ctx, client)
	const streamARN = "arn:aws:dynamodb:us-east-1:000000000000:table/owned-source/stream/owned-epoch"
	const shard, otherShard, term = "shardId-001", "shardId-002", 12 * time.Second
	newReader := func(wire protectedShardLeaseClient) *protectedShardLeases {
		t.Helper()
		r, err := newProtectedShardLeases(wire, table, "owned-source", streamARN, 30*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	a, b := newReader(client), newReader(client)
	type outcome struct {
		value protectedShardLease
		err   error
	}
	base := make(chan struct{})
	got := make(chan outcome, 2)
	for idx, reader := range []*protectedShardLeases{a, b} {
		owner := []string{"reader-a", "reader-b"}[idx]
		go func() {
			<-base
			lease, err := reader.acquire(ctx, shard, owner, term)
			got <- outcome{lease, err}
		}()
	}
	close(base)
	v, w := <-got, <-got
	if v.err != nil {
		v, w = w, v
	}
	if v.err != nil || v.value.epoch != 1 || (!errors.Is(w.err, ErrNotClaimable) && !errors.Is(w.err, ErrLeaseLost)) {
		t.Fatalf("expected exactly one reader: %v / %v", v.err, w.err)
	}
	leader := v.value.issuer
	if _, err := b.acquire(ctx, otherShard, "reader-b", term); err != nil {
		t.Fatalf("independent shard was blocked: %v", err)
	}
	current, err := leader.checkpoint(ctx, v.value, "99999999999999999999999999999999999999")
	if err != nil {
		t.Fatal(err)
	}
	renewed, err := leader.renew(ctx, current, term+time.Second)
	if err != nil || renewed.epoch != current.epoch || renewed.sequence != current.sequence {
		t.Fatalf("renewal lost checkpoint or epoch: %v", err)
	}
	if _, err := leader.checkpoint(ctx, current, "100000000000000000000000000000000000000"); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("pre-renewal snapshot remained writable: %v", err)
	}

	// Retire the fixture row without sleeping; the old token still carries a
	// live local deadline, so denial must come from the database comparison.
	// 无需休眠即可让测试记录过期；旧令牌携带的本地截止仍有效，因此必须由数据库拒绝。
	if _, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &table, Key: leader.key(shard), UpdateExpression: aws.String("SET expires_ns = :past"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":past": protectedInt(time.Now().Add(-time.Second).UnixNano())},
	}); err != nil {
		t.Fatal(err)
	}
	fresh := newReader(hiddenShardWrite{client})
	takeover, err := fresh.acquire(ctx, shard, renewed.owner, term)
	if err != nil || takeover.epoch != 2 || takeover.sequence != renewed.sequence {
		t.Fatalf("same-owner epoch takeover did not preserve safe prefix: %v", err)
	}
	const successor = hiddenSuccessor
	if _, err := leader.checkpoint(ctx, renewed, successor); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("retired epoch could still advance: %v", err)
	}
	if _, err := fresh.checkpoint(ctx, takeover, takeover.sequence); !errors.Is(err, ErrInvalid) {
		t.Fatalf("equal checkpoint did not fail closed: %v", err)
	}
	observed, err := fresh.read(ctx, shard)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fresh.checkpoint(ctx, observed, successor); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a read alone minted an ownership capability: %v", err)
	}
	if result, err := fresh.checkpoint(ctx, takeover, successor); !errors.Is(err, ErrUnknown) || result.epoch != 0 {
		t.Fatalf("ambiguous write incorrectly yielded a usable lease: %v", err)
	}
	restored, err := fresh.read(ctx, shard)
	if err != nil || restored.sequence != successor || restored.epoch != takeover.epoch {
		t.Fatalf("new strong read did not observe the applied checkpoint: %v", err)
	}
}

func verifyProtectedShardPublishHandoff(t *testing.T, ctx context.Context, client *dynamodb.Client, controlTable, sourceTable string, appender *ProtectedWorldAppender, route channel.WorldChannelKey, first, second message.ID) {
	t.Helper()
	_, streamARN, shard, closeStream := openOwnedTableStream(t, ctx, sourceTable)
	defer closeStream()
	old, err := newProtectedShardLeases(client, controlTable, sourceTable, streamARN, 30*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	l, err := old.acquire(ctx, shard, "old-reader", 12*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c, err := appender.claimFromShard(ctx, route, first, l, false)
	if err != nil {
		t.Fatal(err)
	}
	// Force takeover between reservation and the publishing marker while the
	// original process still has a live command deadline.
	// 在预留与发布标记之间触发接管，原进程的命令截止仍然有效。
	if _, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &controlTable, Key: old.key(shard), UpdateExpression: aws.String("SET expires_ns = :past"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":past": protectedInt(time.Now().Add(-time.Second).UnixNano())},
	}); err != nil {
		t.Fatal(err)
	}
	next, err := newProtectedShardLeases(client, controlTable, sourceTable, streamARN, 30*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := next.acquire(ctx, shard, "new-reader", 12*time.Second)
	if err != nil || replacement.epoch != l.epoch+1 || !time.Now().Before(c.state.deadline) {
		t.Fatalf("handoff failed to keep the stale command live: %v", err)
	}
	if err := appender.PublishClaim(ctx, c, func(context.Context, ProtectedWorldIntent) error {
		t.Fatal("the retired reader entered the broker callback")
		return nil
	}); !errors.Is(err, ErrUnknown) {
		t.Fatalf("the stale marker was not stopped: %v", err)
	}
	if bad, err := appender.claimFromShard(ctx, route, second, l, false); bad != nil || !errors.Is(err, ErrNotClaimable) {
		t.Fatalf("a retired reader could claim a new intent: %v", err)
	}
	actual, err := appender.claimFromShard(ctx, route, second, replacement, false)
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	if err := appender.PublishClaim(ctx, actual, func(_ context.Context, got ProtectedWorldIntent) error {
		seen++
		if got.Envelope.ID() != second || got.Route != route {
			t.Fatal("replacement received a different intent")
		}
		return nil
	}); err != nil || seen != 1 {
		t.Fatalf("current reader did not complete a single callback: %v", err)
	}
	t.Log("A retired shard reader was fenced in claim and publishing; the current reader dispatched once")
}
