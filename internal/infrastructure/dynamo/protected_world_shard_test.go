package dynamo

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	stream "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type closedProtectedStream struct {
	protectedWorldStreamClient
	reads int
}

func (s *closedProtectedStream) GetRecords(context.Context, *dynamodbstreams.GetRecordsInput, ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetRecordsOutput, error) {
	s.reads++
	return &dynamodbstreams.GetRecordsOutput{Records: []stream.Record{{
		EventName: stream.OperationTypeModify, Dynamodb: &stream.StreamRecord{SequenceNumber: aws.String("11")},
	}}}, nil
}

func TestProtectedWorldShardRunRetainsClosedShardPrefixWithoutReopening(t *testing.T) {
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	room, _ := channel.ParseChannelID("room")
	route, err := channel.NewWorldChannelKey(tenant, world, room)
	if err != nil {
		t.Fatal(err)
	}
	source := &closedProtectedStream{}
	worker := &ProtectedWorldShard{
		appender: &ProtectedWorldAppender{requireRouteGrant: true}, client: source,
		after: "10", iterator: "owned", owner: "owner", route: route,
		dispatch: func(context.Context, channel.WorldChannelKey, message.ID, string) error {
			t.Fatal("a closed shard's unrelated record must not dispatch")
			return ErrUnknown
		},
	}
	if got, err := worker.Run(t.Context(), 99*time.Millisecond); !errors.Is(err, ErrInvalid) || got != "10" || source.reads != 0 {
		t.Fatalf("unsafe poll interval entered provider: cursor %q, error %v, reads %d", got, err, source.reads)
	}
	if got, err := worker.Run(t.Context(), 100*time.Millisecond); !errors.Is(err, ErrProtectedShardClosed) || got != "11" || source.reads != 1 {
		t.Fatalf("closed shard lost its safe prefix: cursor %q, error %v, reads %d", got, err, source.reads)
	}
	if got, err := worker.Poll(t.Context()); !errors.Is(err, ErrProtectedShardClosed) || got != "11" || source.reads != 1 {
		t.Fatalf("closed shard was reopened: cursor %q, error %v, reads %d", got, err, source.reads)
	}
}
