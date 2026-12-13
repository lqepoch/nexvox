package dynamo

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func TestProtectedWorldDueCursorCannotChangeScope(t *testing.T) {
	tab := "owned-test"
	key := [32]byte{7}
	ti, _ := channel.ParseTenantID("fixture-tenant")
	wo, _ := channel.ParseWorldID("fixture-world")
	ro, _ := channel.ParseChannelID("fixture-room")
	xr, _ := channel.ParseChannelID("fixture-room-two")
	route, _ := channel.NewWorldChannelKey(ti, wo, ro)
	otherRoute, _ := channel.NewWorldChannelKey(ti, wo, xr)
	id, _ := message.ParseID("fixture-message")
	at := time.Unix(1785758410, 3).UTC()
	row, err := protectedWorldDueMarker(route, id, at, 17)
	if err != nil {
		t.Fatal(err)
	}
	lane := protectedWorldDueLane(route, id)
	count := 0
	provider := dueMockQuery(func(_ context.Context, in *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
		count++
		if aws.ToString(in.TableName) != tab || !aws.ToBool(in.ConsistentRead) || in.FilterExpression != nil ||
			aws.ToInt32(in.Limit) != duePageLimit || in.ExpressionAttributeNames["#rev"] != "send_grant_revision" ||
			getString(in.ExpressionAttributeValues, ":pk") != getString(row, "pk") {
			t.Fatal("protected query lost its exact route, projection, or bounded consistency")
		}
		if count == 2 {
			if len(in.ExclusiveStartKey) != 2 || getString(in.ExclusiveStartKey, "sk") != getString(row, "sk") {
				t.Fatal("valid continuation did not use the protected witnessed key")
			}
			return &dynamodb.QueryOutput{}, nil
		}
		return &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{row}, LastEvaluatedKey: map[string]types.AttributeValue{
			"pk": row["pk"], "sk": row["sk"],
		}}, nil
	})
	r, err := newProtectedWorldDueReader(provider, tab, route, key)
	if err != nil {
		t.Fatal(err)
	}
	first, err := r.lanePage(t.Context(), lane, at, 6, nil)
	if err != nil || len(first.wakes) != 1 || first.next == nil || first.wakes[0].revision != 17 {
		t.Fatal("protected page failed to validate its exact wake and continuation", err)
	}
	other, _ := newProtectedWorldDueReader(provider, tab, otherRoute, key)
	forged := *first.next
	forged.mac[0] ^= 8
	for _, tc := range []struct {
		reader *protectedWorldDueReader
		lane   uint8
		cutoff time.Time
		epoch  uint64
		cursor *dueCheckpoint
	}{
		{other, lane, at, 6, first.next},
		{r, lane, at, 7, first.next},
		{r, lane, at.Add(time.Nanosecond), 6, first.next},
		{r, (lane + 1) % maxDueShards, at, 6, first.next},
		{r, lane, at, 6, &forged},
	} {
		out, err := tc.reader.lanePage(t.Context(), tc.lane, tc.cutoff, tc.epoch, tc.cursor)
		if !errors.Is(err, errDuePlan) || len(out.wakes) != 0 || out.next != nil || count != 1 {
			t.Fatal("rewritten protected continuation reached the provider")
		}
	}
	if tail, err := r.lanePage(t.Context(), lane, at, 6, first.next); err != nil || len(tail.wakes) != 0 || tail.next != nil || count != 2 {
		t.Fatal("valid protected cursor did not complete the witnessed sweep", err)
	}
}
