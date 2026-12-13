package dynamo

import (
	"errors"
	"maps"
	"testing"

	stream "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestProtectedGenerationNotice(t *testing.T) {
	s := func(v string) stream.AttributeValue { return &stream.AttributeValueMemberS{Value: v} }
	n := func(v string) stream.AttributeValue { return &stream.AttributeValueMemberN{Value: v} }
	tenant, _ := channel.ParseTenantID("test-tenant")
	account, _ := identity.ParseUserID("test-account")
	bindingKey := protectedBindingKey(tenant, account)
	keys := map[string]stream.AttributeValue{"pk": s(protectedText(bindingKey["pk"])), "sk": s("v1")}
	before := maps.Clone(keys)
	maps.Copy(before, map[string]stream.AttributeValue{
		"schema": s(bindingSchema), "tenant": s(tenant.String()), "account": s(account.String()),
		"character": s("test-character"), "world": s("test-world"), "generation": n("1"),
		"binding_revision": n("5"), "valid_ns": n("1810000000000000000"), "active": &stream.AttributeValueMemberBOOL{Value: true},
	})
	for _, tc := range []struct {
		name string
		edit func(*stream.Record)
		want bool
		bad  bool
	}{
		{name: "exact generation", want: true},
		{name: "ordinary modification", edit: func(r *stream.Record) { r.Dynamodb.NewImage["generation"] = n("1") }},
		{name: "other row", edit: func(r *stream.Record) { r.Dynamodb.Keys["pk"] = s("session#different") }},
		{name: "missing old image", bad: true, edit: func(r *stream.Record) { r.Dynamodb.OldImage = nil }},
		{name: "wrong account", bad: true, edit: func(r *stream.Record) { r.Dynamodb.NewImage["account"] = s("different") }},
		{name: "identity changed", bad: true, edit: func(r *stream.Record) { r.Dynamodb.NewImage["character"] = s("different") }},
		{name: "generation skip", bad: true, edit: func(r *stream.Record) { r.Dynamodb.NewImage["generation"] = n("3") }},
		{name: "revision unchanged", bad: true, edit: func(r *stream.Record) { r.Dynamodb.NewImage["binding_revision"] = n("5") }},
		{name: "disabled binding", bad: true, edit: func(r *stream.Record) {
			r.Dynamodb.NewImage["active"] = &stream.AttributeValueMemberBOOL{Value: false}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ev := stream.Record{EventName: stream.OperationTypeModify, Dynamodb: &stream.StreamRecord{
				Keys: maps.Clone(keys), OldImage: maps.Clone(before), NewImage: maps.Clone(before),
			}}
			ev.Dynamodb.NewImage["generation"], ev.Dynamodb.NewImage["binding_revision"] = n("2"), n("6")
			if tc.edit != nil {
				tc.edit(&ev)
			}
			notice, ok, err := ProtectedGenerationNotice(ev)
			if ok != tc.want || (err != nil) != tc.bad || (tc.bad && !errors.Is(err, ErrInvalidGenerationNotice)) {
				t.Fatalf("got accepted=%t, error=%v", ok, err)
			}
			if ok && (notice.Principal.Tenant() != tenant || notice.Principal.User() != account.String() || notice.Generation != 2) {
				t.Fatal("notice did not preserve the exact principal and generation")
			}
			if !ok && notice != (GenerationNotice{}) {
				t.Fatal("ignored or invalid record emitted notice data")
			}
		})
	}
}
