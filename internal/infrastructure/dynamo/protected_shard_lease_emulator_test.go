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

	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

type hiddenShardWrite struct{ *dynamodb.Client }

func (c hiddenShardWrite) PutItem(ctx context.Context, in *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	if _, err := c.Client.PutItem(ctx, in, opts...); err != nil {
		return nil, err
	}
	return nil, errors.New("owned fixture hid the acknowledged write")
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
	fresh := newReader(client)
	takeover, err := fresh.acquire(ctx, shard, renewed.owner, term)
	if err != nil || takeover.epoch != 2 || takeover.sequence != renewed.sequence {
		t.Fatalf("same-owner epoch takeover did not preserve safe prefix: %v", err)
	}
	const successor = "100000000000000000000000000000000000000"
	if _, err := leader.checkpoint(ctx, renewed, successor); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("retired epoch could still advance: %v", err)
	}
	if _, err := fresh.checkpoint(ctx, takeover, takeover.sequence); !errors.Is(err, ErrInvalid) {
		t.Fatalf("equal checkpoint did not fail closed: %v", err)
	}
	missingReply := newReader(hiddenShardWrite{client})
	internal, err := missingReply.read(ctx, shard)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := missingReply.checkpoint(ctx, internal, successor); !errors.Is(err, ErrUnknown) || result.epoch != 0 {
		t.Fatalf("ambiguous write incorrectly yielded a usable lease: %v", err)
	}
	restored, err := fresh.read(ctx, shard)
	if err != nil || restored.sequence != successor || restored.epoch != takeover.epoch {
		t.Fatalf("new strong read did not observe the applied checkpoint: %v", err)
	}
}
