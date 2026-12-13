package dynamo

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	stream "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func TestProtectedWorldPageCheckpointSequence(t *testing.T) {
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	room, _ := channel.ParseChannelID("room")
	route, err := channel.NewWorldChannelKey(tenant, world, room)
	if err != nil {
		t.Fatal(err)
	}
	app := &ProtectedWorldAppender{requireRouteGrant: true}
	dispatch := func(context.Context, channel.WorldChannelKey, message.ID, string) error {
		t.Fatal("an unrelated record must not dispatch")
		return ErrUnknown
	}
	record := func(s string) stream.Record {
		return stream.Record{EventName: stream.OperationTypeModify, Dynamodb: &stream.StreamRecord{SequenceNumber: aws.String(s)}}
	}
	for _, tc := range []struct {
		name, after, want string
		page              []stream.Record
		err               error
	}{
		{"ordered decimal boundary", "9", "100", []stream.Record{record("10"), record("100")}, nil},
		{"equal padded sequence", "9", "9", []stream.Record{record("0009")}, ErrInvalidWorldWake},
		{"unordered page", "1", "1", []stream.Record{record("5"), record("3")}, ErrInvalidWorldWake},
		{"malformed sequence", "9", "9", []stream.Record{record("10"), record("+11")}, ErrInvalidWorldWake},
		{"invalid final record", "9", "9", []stream.Record{record("10"), {}}, ErrInvalidWorldWake},
		{"page limit", "9", "9", make([]stream.Record, protectedWorldPageLimit+1), ErrInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next, err := app.ProcessProtectedWorldPage(t.Context(), route, "test-owner", tc.after, tc.page, dispatch)
			if next != tc.want || !errors.Is(err, tc.err) {
				t.Fatalf("got checkpoint %q and error %v, want %q and %v", next, err, tc.want, tc.err)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if last, err := app.ProcessProtectedWorldPage(ctx, route, "test-owner", "10", nil, dispatch); last != "10" || !errors.Is(err, context.Canceled) {
		t.Fatal("a canceled owner returned a successful checkpoint")
	}
}
