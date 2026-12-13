package dynamo

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	stream "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
)

type trimmedFixture struct {
	ownedStreamContract
	atIterator       bool
	iterators, pages int
}

func (f *trimmedFixture) GetShardIterator(_ context.Context, in *dynamodbstreams.GetShardIteratorInput, _ ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetShardIteratorOutput, error) {
	f.iterators++
	if in.ShardIteratorType != stream.ShardIteratorTypeAfterSequenceNumber || aws.ToString(in.SequenceNumber) != "10" {
		return nil, errors.New("test reader rewound unexpectedly")
	}
	if f.atIterator {
		return nil, &stream.TrimmedDataAccessException{}
	}
	return &dynamodbstreams.GetShardIteratorOutput{ShardIterator: aws.String("owned")}, nil
}

func (f *trimmedFixture) GetRecords(_ context.Context, _ *dynamodbstreams.GetRecordsInput, _ ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetRecordsOutput, error) {
	f.pages++
	return nil, &stream.TrimmedDataAccessException{}
}

func TestTrimmedOwnedStreamHoldsKnownCursor(t *testing.T) {
	for _, atIterator := range []bool{true, false} {
		f := &trimmedFixture{atIterator: atIterator}
		w := &ProtectedWorldShard{appender: &ProtectedWorldAppender{}, client: f, after: "10"}
		for range 4 {
			at, err := w.Poll(t.Context())
			if at != "10" || !errors.Is(err, ErrProtectedShardHistoryTrimmed) {
				t.Fatalf("retention gap was not explicitly held: %q %v", at, err)
			}
		}
		wantPages := 1
		if atIterator {
			wantPages = 0
		}
		if f.iterators != 1 || f.pages != wantPages {
			t.Fatalf("retention gap was repeatedly retried: %d %d", f.iterators, f.pages)
		}
	}
}
