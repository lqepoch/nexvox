package dynamo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

type bindingReadFunc func(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)

func (f bindingReadFunc) GetItem(ctx context.Context, input *dynamodb.GetItemInput, options ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return f(ctx, input, options...)
}

func TestCognitoDirectoryReadsOneApprovedExactBinding(t *testing.T) {
	const issuer, subject, table = "https://directory-fixture.invalid/pool", "external-id", "dedicated-directory"
	external := identity.IssuerSubject{Issuer: issuer, Subject: subject}
	tenant, _ := channel.ParseTenantID("tenant-approved")
	account, _ := identity.ParseUserID("trusted-local-account")
	until := time.Now().UTC().Add(time.Minute)
	hash := sha256.Sum256([]byte(issuer + "\x00" + subject))
	pk := "cognito-binding#" + hex.EncodeToString(hash[:])
	row := func() map[string]types.AttributeValue {
		return map[string]types.AttributeValue{
			"pk": protectedS(pk), "sk": protectedS("v1"), "schema": protectedS(cognitoBindingSchema),
			"issuer": protectedS(issuer), "subject": protectedS(subject), "tenant": protectedS(tenant.String()),
			"account": protectedS(account.String()), "active": &types.AttributeValueMemberBOOL{Value: true},
			"valid_ns": protectedInt(until.UnixNano()),
		}
	}
	for _, tc := range []struct {
		name     string
		external identity.IssuerSubject
		edit     func(map[string]types.AttributeValue)
		opErr    error
		want     error
		lookup   bool
	}{
		{name: "exact approved", external: external, lookup: true},
		{name: "unapproved issuer", external: identity.IssuerSubject{Issuer: issuer + "/elsewhere", Subject: subject}, want: identity.ErrNoBinding},
		{name: "control byte", external: identity.IssuerSubject{Issuer: issuer, Subject: subject + "\x00"}, want: identity.ErrNoBinding},
		{name: "unmatched row", external: external, edit: func(m map[string]types.AttributeValue) { m["subject"] = protectedS("different") }, want: identity.ErrUnavailable, lookup: true},
		{name: "wrong account tenant", external: external, edit: func(m map[string]types.AttributeValue) { m["tenant"] = protectedS("other") }, want: identity.ErrUnavailable, lookup: true},
		{name: "expired authority", external: external, edit: func(m map[string]types.AttributeValue) {
			m["valid_ns"] = protectedInt(until.Add(-2 * time.Minute).UnixNano())
		}, want: identity.ErrNoBinding, lookup: true},
		{name: "disabled authority", external: external, edit: func(m map[string]types.AttributeValue) { m["active"] = &types.AttributeValueMemberBOOL{} }, want: identity.ErrNoBinding, lookup: true},
		{name: "fault is scrubbed", external: external, opErr: errors.New("private provider detail"), want: identity.ErrUnavailable, lookup: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			var entered time.Time
			resolver, err := NewCognitoBindingResolver(CognitoBindingConfig{Issuer: issuer, Tenant: tenant, Table: table, Timeout: time.Second},
				bindingReadFunc(func(ctx context.Context, req *dynamodb.GetItemInput, options ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
					entered = time.Now().UTC()
					calls++
					if req.TableName == nil || *req.TableName != table || req.ConsistentRead == nil || !*req.ConsistentRead ||
						len(req.Key) != 2 || protectedText(req.Key["pk"]) != pk || protectedText(req.Key["sk"]) != "v1" || len(options) != 1 {
						t.Fatal("lookup did not use one fixed exact strong-read contract")
					}
					if deadline, ok := ctx.Deadline(); !ok || deadline.After(entered.Add(time.Second)) {
						t.Fatal("lookup lacked its bounded deadline")
					}
					data := row()
					if tc.edit != nil {
						tc.edit(data)
					}
					return &dynamodb.GetItemOutput{Item: data}, tc.opErr
				}))
			if err != nil {
				t.Fatal(err)
			}
			before := time.Now().UTC()
			got, err := resolver.ResolveBinding(t.Context(), tc.external)
			if err != tc.want || (calls == 1) != tc.lookup || calls > 1 {
				t.Fatalf("lookup decision or operation count mismatch: %v, %d", err, calls)
			}
			if tc.want == nil {
				if got.External != external || got.Tenant != tenant || got.User != account || !got.ValidUntil.Equal(until) ||
					got.ObservedAt.Before(before) || got.ObservedAt.After(entered) {
					t.Fatal("resolved row used an incorrect scope or restamped freshness")
				}
			} else if got != (identity.Binding{}) {
				t.Fatal("failed resolution returned identity evidence")
			}
		})
	}
}

type bindingPastDeadline struct{ context.Context }

func (bindingPastDeadline) Deadline() (time.Time, bool) { return time.Unix(1, 0), true }

func TestCognitoDirectoryEffectiveDeadline(t *testing.T) {
	ctx := bindingPastDeadline{t.Context()}
	if ctx.Err() != nil || bindingLookupTimely(ctx, time.Now()) {
		t.Fatal("stale directory response could pass while cancellation has not propagated")
	}
}
