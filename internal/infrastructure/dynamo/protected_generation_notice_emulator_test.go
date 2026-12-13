package dynamo

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"

	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

// Use the owned table's sole stream without pretending to implement a production reader.
// 使用自有测试表的唯一数据流，不将此实现视为生产流消费者。
func awaitEmulatorGenerationNotice(t *testing.T, ctx context.Context, table string, principal sessionregistry.Principal) GenerationNotice {
	t.Helper()
	var found GenerationNotice
	awaitOwnedStreamRecord(t, ctx, table, func(record types.Record) bool {
		notice, ok, err := ProtectedGenerationNotice(record)
		if err != nil {
			t.Fatal(err)
		}
		if ok && notice.Principal == principal {
			found = notice
			return true
		}
		return false
	})
	return found
}

func openOwnedTableStream(t *testing.T, ctx context.Context, table string) (*dynamodbstreams.Client, string, string, func()) {
	t.Helper()
	emulator, err := localfixture.OpenAWSEmulator(ctx, os.Getenv(localfixture.AWSEmulatorDirEnv))
	if err != nil {
		t.Fatal(err)
	}
	closeClient := sync.OnceFunc(func() { emulator.Close() })
	t.Cleanup(closeClient)
	config := emulator.SDK()
	config.AccountIDEndpointMode = aws.AccountIDEndpointModeDisabled
	client := dynamodbstreams.NewFromConfig(config)
	streams, err := client.ListStreams(ctx, &dynamodbstreams.ListStreamsInput{TableName: &table})
	if err != nil {
		t.Fatal(err)
	}
	if len(streams.Streams) != 1 || streams.LastEvaluatedStreamArn != nil || aws.ToString(streams.Streams[0].TableName) != table {
		t.Fatal("expected one stream for the owned table")
	}
	arn := streams.Streams[0].StreamArn
	description, err := client.DescribeStream(ctx, &dynamodbstreams.DescribeStreamInput{StreamArn: arn})
	if err != nil {
		t.Fatal(err)
	}
	d := description.StreamDescription
	if d == nil || aws.ToString(d.StreamArn) != aws.ToString(arn) || aws.ToString(d.TableName) != table ||
		d.StreamViewType != types.StreamViewTypeNewAndOldImages || len(d.Shards) != 1 || d.LastEvaluatedShardId != nil {
		t.Fatal("expected the owned fixture stream to have one shard with old and new images")
	}
	return client, aws.ToString(arn), aws.ToString(d.Shards[0].ShardId), closeClient
}

func awaitOwnedStreamRecord(t *testing.T, ctx context.Context, table string, want func(types.Record) bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	client, arn, shard, closeClient := openOwnedTableStream(t, ctx, table)
	defer closeClient()
	position, err := client.GetShardIterator(ctx, &dynamodbstreams.GetShardIteratorInput{
		StreamArn: &arn, ShardId: &shard, ShardIteratorType: types.ShardIteratorTypeTrimHorizon,
	})
	if err != nil {
		t.Fatal(err)
	}
	iterator := position.ShardIterator
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for aws.ToString(iterator) != "" {
		page, err := client.GetRecords(ctx, &dynamodbstreams.GetRecordsInput{ShardIterator: iterator, Limit: aws.Int32(32)})
		if err != nil {
			t.Fatal(err)
		}
		for _, record := range page.Records {
			if want(record) {
				return
			}
		}
		iterator = page.NextShardIterator
		select {
		case <-ctx.Done():
			t.Fatal("the owned stream did not report the expected record")
		case <-ticker.C:
		}
	}
	t.Fatal("the owned stream ended before the expected record")
}
