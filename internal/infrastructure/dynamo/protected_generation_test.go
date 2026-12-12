package dynamo

import (
	"context"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/sessionrevocation"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type generationProbe struct {
	SessionAuthorityClient
	row   map[string]types.AttributeValue
	calls atomic.Int64
	write func(*dynamodb.TransactWriteItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error)
}

func (p *generationProbe) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	if !aws.ToBool(in.ConsistentRead) || !protectedExactKey(p.row, in.Key) {
		return nil, errors.New("unexpected read")
	}
	return &dynamodb.GetItemOutput{Item: p.row}, nil
}
func (p *generationProbe) TransactWriteItems(_ context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	p.calls.Add(1)
	return p.write(in, opts...)
}

func TestProtectedGenerationExactFenceAndAmbiguousOutcome(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	tenant, _ := channel.ParseTenantID("owned-tenant")
	foreign, _ := channel.ParseTenantID("foreign-tenant")
	account, _ := identity.ParseUserID("owned-account")
	world, _ := channel.ParseWorldID("owned-world")
	character, _ := message.ParseID("owned-character")
	actor := identity.ProtectedActor{Tenant: tenant, Account: account, World: world, Character: character, Generation: 4, Revision: 7}
	principal, _ := sessionregistry.NewPrincipal(tenant, account.String())
	wrong, _ := sessionregistry.NewPrincipal(foreign, account.String())
	key := protectedBindingKey(tenant, account)
	row := protectedActorItem(actor)
	row["pk"], row["sk"], row["schema"] = key["pk"], key["sk"], protectedS(bindingSchema)
	row["active"], row["valid_ns"] = &types.AttributeValueMemberBOOL{Value: true}, protectedInt(time.Now().Add(time.Minute).UnixNano())
	probe := &generationProbe{row: row}
	writer, err := NewProtectedGeneration("private-test-authority", probe, actor)
	if err != nil {
		t.Fatal(err)
	}
	probe.write = func(in *dynamodb.TransactWriteItemsInput, options ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
		t.Helper()
		o := dynamodb.Options{}
		for _, apply := range options {
			apply(&o)
		}
		if _, ok := o.Retryer.(aws.NopRetryer); !ok || o.RetryMaxAttempts != 1 || len(in.TransactItems) != 1 {
			t.Fatal("write is not a single non-retried CAS")
		}
		u := in.TransactItems[0].Update
		if u == nil || !protectedExactKey(row, u.Key) || aws.ToString(u.UpdateExpression) != "SET #g = :ng, #r = :nr" {
			t.Fatal("wrong binding mutation")
		}
		vals := u.ExpressionAttributeValues
		if protectedReadUint(vals[":g"]) != 4 || protectedReadUint(vals[":r"]) != 7 || protectedReadUint(vals[":ng"]) != 5 || protectedReadUint(vals[":nr"]) != 8 || vals[":v"] == nil {
			t.Fatal("missing generation, revision or expiry fence")
		}
		// Model a lost acknowledgement only; official Local verifies the actual write.
		// 仅模拟应答丢失；真实写入由官方本地模拟器验证。
		row["generation"], row["binding_revision"] = vals[":ng"], vals[":nr"]
		return nil, errors.New("lost result")
	}
	if _, err := writer.CompareAndAdvance(ctx, wrong, 4); !errors.Is(err, sessionrevocation.ErrInvalid) {
		t.Fatal("foreign principal was not denied")
	}
	if _, err := writer.CompareAndAdvance(ctx, principal, 3); !errors.Is(err, sessionrevocation.ErrUnconfirmed) {
		t.Fatal("stale expected generation was not denied")
	}
	for _, name := range []string{"world", "character"} {
		original := row[name]
		row[name] = protectedS("remapped")
		if _, err := writer.CompareAndAdvance(ctx, principal, 4); !errors.Is(err, sessionrevocation.ErrUnconfirmed) {
			t.Fatal("remapped binding was not denied")
		}
		row[name] = original
	}
	row["binding_revision"] = protectedUint(math.MaxUint64)
	if _, err := writer.CompareAndAdvance(ctx, principal, 4); !errors.Is(err, sessionrevocation.ErrExhausted) {
		t.Fatal("revision wrap was not denied")
	}
	row["binding_revision"] = protectedUint(7)
	if probe.calls.Load() != 0 {
		t.Fatal("denied attempt wrote")
	}
	owner, err := sessionrevocation.New(writer, sessionrevocation.Config{AuthorityTimeout: time.Second, ReconcileTimeout: time.Second,
		Registry: sessionregistry.Config{GlobalLimit: 1, PerUserLimit: 1, ConcurrentNotify: 1, Timeout: time.Second, RetryDelay: time.Second, Now: time.Now}})
	if err != nil {
		t.Fatal(err)
	}
	result, err := owner.Revoke(ctx, principal, 4)
	if err != nil || result.Generation != 5 || result.Evidence != sessionrevocation.ObservedNewer || probe.calls.Load() != 1 {
		t.Fatal("ambiguous write was incorrectly attributed or resubmitted")
	}
}
