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
	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

func TestAWSEmulatorPrivateBlockFencesBothDirections(t *testing.T) {
	if os.Getenv(localfixture.AWSEmulatorDirEnv) == "" || os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires the signed owned AWS Emulator")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	table := localfixture.Table(t, ctx, client)
	tenant, _ := channel.ParseTenantID("private-local")
	alice, _ := channel.NewPrivateParticipant(tenant, "alice")
	bob, _ := channel.NewPrivateParticipant(tenant, "bob")
	pair, _ := channel.NewPrivatePair(alice, bob)
	set := func(owner, peer channel.PrivateParticipant, revision uint64, block, timed bool) {
		t.Helper()
		item := privateBlockKey(owner, peer)
		item["schema"], item["profile"] = str(privateBlockSchema), str("explicit-block-only")
		item["tenant"], item["owner"], item["peer"] = str(tenant.String()), str(owner.Account()), str(peer.Account())
		item["revision"] = protectedUint(revision)
		item["blocked"], item["timed_mute"] = &types.AttributeValueMemberBOOL{Value: block}, &types.AttributeValueMemberBOOL{Value: timed}
		if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: item}); err != nil {
			t.Fatal(err)
		}
	}
	set(alice, bob, 1, false, false)
	if _, err := readPrivateBlockFence(ctx, client, table, pair); !errors.Is(err, privatepolicy.ErrUnavailable) {
		t.Fatal("missing reciprocal state was treated as unblocked", err)
	}
	set(bob, alice, 1, false, false)
	read := func() privateBlockFence {
		t.Helper()
		f, err := readPrivateBlockFence(ctx, client, table, pair)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	stale := read()
	try := func(f privateBlockFence, marker string, want bool) {
		t.Helper()
		rows := f.checks(table)
		if len(rows) != 2 {
			t.Fatal("missing exact pair conditions")
		}
		item := map[string]types.AttributeValue{"pk": str("owned-witness#" + marker), "sk": str("v1")}
		rows = append(rows, types.TransactWriteItem{Put: &types.Put{TableName: &table, Item: item, ConditionExpression: aws.String("attribute_not_exists(pk)")}})
		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: rows}, singleAttempt)
		var canceled *types.TransactionCanceledException
		if (want && err != nil) || (!want && !errors.As(err, &canceled)) {
			t.Fatal("owned transaction did not match the expected bilateral fence outcome", err)
		}
	}
	set(bob, alice, 2, true, false)
	try(stale, "peer-withheld", false)
	if _, err := readPrivateBlockFence(ctx, client, table, pair); !errors.Is(err, privatepolicy.ErrConcealed) {
		t.Fatal("new read granted access across a peer block", err)
	}
	set(bob, alice, 3, false, false)
	try(stale, "old-after-unblock", false)
	latest := read()
	set(alice, bob, 2, true, false)
	try(latest, "actor-withheld", false)
	set(alice, bob, 3, false, true)
	if _, err := readPrivateBlockFence(ctx, client, table, pair); !errors.Is(err, privatepolicy.ErrConcealed) {
		t.Fatal("unsupported timed state did not deny", err)
	}
	set(alice, bob, 4, false, false)
	try(read(), "current-observed", true)
	for _, marker := range []string{"peer-withheld", "old-after-unblock", "actor-withheld"} {
		got, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{"pk": str("owned-witness#" + marker), "sk": str("v1")}})
		if err != nil || got == nil || len(got.Item) != 0 {
			t.Fatal("a denied fence left a transaction witness", err)
		}
	}
}
