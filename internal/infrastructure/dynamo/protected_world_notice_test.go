package dynamo

import (
	"errors"
	"testing"

	stream "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
)

func TestProtectedWorldWakeIsOnlyAnExactGuardedInsert(t *testing.T) {
	attr := func(s string) stream.AttributeValue { return &stream.AttributeValueMemberS{Value: s} }
	const pk = "TENANT#tenant#PROTECTED-OUTBOX#message"
	record := func() stream.Record {
		return stream.Record{EventName: stream.OperationTypeInsert, Dynamodb: &stream.StreamRecord{
			Keys: map[string]stream.AttributeValue{"pk": attr(pk), "sk": attr(outboxSK)},
			NewImage: map[string]stream.AttributeValue{
				"pk": attr(pk), "sk": attr(outboxSK), "tenant": attr("tenant"), "world": attr("world"), "channel": attr("room"),
				"schema": attr(protectedWorldOutboxSchema), "message_id": attr("message"), "state": attr("pending"),
				"accepted_at": attr("2026-12-13T00:00:00Z"), "send_grant_revision": &stream.AttributeValueMemberN{Value: "5"},
			},
		}}
	}
	if found, ok, err := DecodeProtectedWorldWake(record()); err != nil || !ok || found.MessageID.String() != "message" || found.Route.Channel().String() != "room" {
		t.Fatal("the exact protected insert was not decoded", err)
	}
	for _, mutate := range []func(*stream.Record){
		func(r *stream.Record) { r.EventName = stream.OperationTypeModify },
		func(r *stream.Record) { r.EventName = stream.OperationTypeRemove },
		func(r *stream.Record) { r.Dynamodb.Keys["pk"] = attr("TENANT#tenant#OUTBOX#message") },
		func(r *stream.Record) { delete(r.Dynamodb.NewImage, "send_grant_revision") },
	} {
		r := record()
		mutate(&r)
		if out, ok, err := DecodeProtectedWorldWake(r); ok || err != nil || out.MessageID.String() != "" {
			t.Fatal("an unrelated event produced a protected wake", err)
		}
	}
	for _, mutate := range []func(*stream.Record){
		func(r *stream.Record) { r.Dynamodb.NewImage["pk"] = attr("TENANT#tenant#PROTECTED-OUTBOX#foreign") },
		func(r *stream.Record) { r.Dynamodb.NewImage["message_id"] = attr("other") },
		func(r *stream.Record) { r.Dynamodb.NewImage["body"] = attr("must-never-be-projected") },
		func(r *stream.Record) {
			r.Dynamodb.NewImage["send_grant_revision"] = &stream.AttributeValueMemberN{Value: "0"}
		},
	} {
		r := record()
		mutate(&r)
		if out, ok, err := DecodeProtectedWorldWake(r); ok || !errors.Is(err, ErrInvalidWorldWake) || out.MessageID.String() != "" {
			t.Fatal("a malformed scoped event did not fail closed", err)
		}
	}
}
