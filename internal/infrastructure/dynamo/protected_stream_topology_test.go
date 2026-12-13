package dynamo

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	stream "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
)

type ownedStreamContract struct {
	describe func(*dynamodbstreams.DescribeStreamInput) *dynamodbstreams.DescribeStreamOutput
	record   func() *dynamodbstreams.GetRecordsOutput
}

func (f ownedStreamContract) DescribeStream(_ context.Context, in *dynamodbstreams.DescribeStreamInput, _ ...func(*dynamodbstreams.Options)) (*dynamodbstreams.DescribeStreamOutput, error) {
	return f.describe(in), nil
}

func (f ownedStreamContract) GetShardIterator(_ context.Context, _ *dynamodbstreams.GetShardIteratorInput, _ ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetShardIteratorOutput, error) {
	return &dynamodbstreams.GetShardIteratorOutput{ShardIterator: aws.String("owned-start")}, nil
}

func (f ownedStreamContract) GetRecords(_ context.Context, _ *dynamodbstreams.GetRecordsInput, _ ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetRecordsOutput, error) {
	return f.record(), nil
}

func ownedTopologyPage(r *protectedShardLeases, last *string, shards ...stream.Shard) *dynamodbstreams.DescribeStreamOutput {
	return &dynamodbstreams.DescribeStreamOutput{StreamDescription: &stream.StreamDescription{
		StreamArn: &r.streamARN, TableName: &r.sourceTable,
		StreamStatus: stream.StreamStatusEnabled, StreamViewType: stream.StreamViewTypeNewAndOldImages,
		Shards: shards, LastEvaluatedShardId: last,
	}}
}

func ownedTopologyShard(id, parent, end string) stream.Shard {
	v := stream.Shard{ShardId: aws.String(id), SequenceNumberRange: &stream.SequenceNumberRange{StartingSequenceNumber: aws.String("1")}}
	if parent != "" {
		v.ParentShardId = aws.String(parent)
	}
	if end != "" {
		v.SequenceNumberRange.EndingSequenceNumber = aws.String(end)
	}
	return v
}

func TestProtectedStreamTopologyChecksEveryPage(t *testing.T) {
	r := &protectedShardLeases{sourceTable: "owned-source", streamARN: "owned-stream"}
	first := ownedTopologyShard("parent", "", "10")
	second := ownedTopologyShard("child", "parent", "")
	for _, variant := range []string{"valid", "duplicate", "cursor-loop", "wrong-source", "cycle", "invalid-range"} {
		t.Run(variant, func(t *testing.T) {
			pages := 0
			client := ownedStreamContract{describe: func(in *dynamodbstreams.DescribeStreamInput) *dynamodbstreams.DescribeStreamOutput {
				pages++
				if aws.ToString(in.StreamArn) != r.streamARN || aws.ToInt32(in.Limit) != protectedTopologyPageLimit {
					t.Fatal("discovery failed to cap or pin the provider request")
				}
				if pages == 1 {
					if in.ExclusiveStartShardId != nil {
						t.Fatal("first page unexpectedly resumed at a cursor")
					}
					if variant == "cycle" {
						return ownedTopologyPage(r, aws.String("parent"), ownedTopologyShard("parent", "child", "10"))
					}
					return ownedTopologyPage(r, aws.String("parent"), first)
				}
				if pages > 2 || aws.ToString(in.ExclusiveStartShardId) != "parent" {
					t.Fatal("invalid pagination or unbounded retry")
				}
				out := ownedTopologyPage(r, nil, second)
				switch variant {
				case "duplicate":
					out.StreamDescription.Shards[0] = first
				case "cursor-loop":
					out.StreamDescription.LastEvaluatedShardId = aws.String("parent")
				case "wrong-source":
					out.StreamDescription.TableName = aws.String("foreign")
				case "invalid-range":
					out.StreamDescription.Shards[0] = ownedTopologyShard("child", "parent", "0")
				}
				return out
			}}
			topology, err := r.discoverProtectedStream(t.Context(), client)
			if variant == "valid" {
				if err != nil || pages != 2 || len(topology) != 2 || topology["child"].parent != "parent" || topology["parent"].end != "10" {
					t.Fatalf("valid paginated lineage rejected: %v", err)
				}
			} else if !errors.Is(err, ErrInvalidWorldWake) || topology != nil {
				t.Fatalf("bad topology returned partial state: %v", err)
			}
		})
	}
}
