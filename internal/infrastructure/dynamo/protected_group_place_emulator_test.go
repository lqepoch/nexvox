package dynamo

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func testOwnedGamePlacement(t *testing.T, ctx context.Context, client *dynamodb.Client, table string, actor identity.ProtectedActor,
	provider *ProtectedGroupSubscription, put func(string, map[string]types.AttributeValue)) {
	t.Helper()
	route, err := channel.ParseWorldRoutingKey(channel.KindParty, actor.Tenant.String(), actor.World.String(), "game-owned-party")
	if err != nil {
		t.Fatal(err)
	}
	writer, _ := message.ParseID("game-owned-placement")
	remover, _ := message.ParseID("game-owned-independent-removal")
	placement, err := NewGroupPlacementOwner(table, client, route, writer, 1)
	if err != nil {
		t.Fatal(err)
	}
	remove, err := NewGroupRemovalOwner(table, client, route, remover, 1)
	if err != nil {
		t.Fatal(err)
	}
	base := func(row map[string]types.AttributeValue, schema string) map[string]types.AttributeValue {
		row["schema"], row["tenant"], row["world"] = str(schema), str(actor.Tenant.String()), str(actor.World.String())
		row["channel"], row["kind"] = str(route.ID().String()), protectedUint(uint64(route.Kind()))
		return row
	}
	yes := &types.AttributeValueMemberBOOL{Value: true}
	definition := base(protectedGroupDefinitionKey(route), protectedGroupDefinitionSchema)
	definition["revision"], definition["active"] = protectedUint(1), yes
	put(table, definition)

	setRoster := func(def, version uint64, allow bool) {
		row := base(groupRosterKey(route, actor.Account), groupRosterSchema)
		row["account"], row["character"] = str(actor.Account.String()), str(actor.Character.String())
		row["generation"], row["binding_revision"] = protectedUint(uint64(actor.Generation)), protectedUint(actor.Revision)
		row["definition_revision"], row["roster_revision"], row["allow"] = protectedUint(def), protectedUint(version), &types.AttributeValueMemberBOOL{Value: allow}
		put(table, row)
	}
	rejectPlace := func(roster, expected uint64) {
		t.Helper()
		if rev, err := placement.Place(ctx, actor, 1, roster, expected); rev != 0 || !errors.Is(err, identity.ErrUnauthenticated) {
			t.Fatal("unqualified game roster produced a placement", err)
		}
	}
	denyRead := func() {
		t.Helper()
		if err := provider.Authorize(ctx, actor, route); !errors.Is(err, identity.ErrUnauthenticated) {
			t.Fatal("unqualified roster activated group admission", err)
		}
	}
	rejectPlace(1, 0)
	grant := base(groupPlacementWriterKey(route, writer), groupPlacementWriterSchema)
	grant["owner"], grant["epoch"], grant["enabled"] = str(writer.String()), protectedUint(1), yes
	put(table, grant)
	rejectPlace(1, 0)
	setRoster(1, 1, false)
	rejectPlace(1, 0)
	denyRead()
	setRoster(1, 2, true)
	rejectPlace(1, 0)
	if revision, err := placement.Place(ctx, actor, 1, 2, 0); revision != 1 || err != nil {
		t.Fatal("exact independent game roster did not add a group member", err)
	}
	wantVersion := func(definition, member uint64) {
		t.Helper()
		want := channel.GroupMembershipVersion{Definition: definition, Member: member}
		if got, err := provider.Observe(ctx, actor, route); err != nil || got != want {
			t.Fatal("signed DynamoDB group observation did not return the exact committed versions", err)
		}
	}
	wantVersion(1, 1)
	rejectPlace(2, 0)
	removal := base(protectedGroupWriterKey(route, remover), protectedGroupWriterSchema)
	removal["owner"], removal["epoch"], removal["enabled"] = str(remover.String()), protectedUint(1), yes
	put(table, removal)
	if revision, err := remove.Revoke(ctx, actor, 1, 1); revision != 2 || err != nil {
		t.Fatal("independent owner did not revoke placed membership", err)
	}
	rejectPlace(2, 2)
	if got, err := provider.Observe(ctx, actor, route); !errors.Is(err, identity.ErrUnauthenticated) || got.Valid() || got.Definition != 0 || got.Member != 0 {
		t.Fatal("denial disclosed a partial or valid membership version", err)
	}
	denyRead()
	setRoster(1, 3, true)
	if revision, err := placement.Place(ctx, actor, 1, 3, 2); revision != 3 || err != nil {
		t.Fatal("a new explicit game roster revision did not place the actor", err)
	}
	wantVersion(1, 3)
	definition["revision"] = protectedUint(2)
	put(table, definition)
	denyRead()
	rejectPlace(3, 3)
	setRoster(2, 3, true)
	if rev, err := placement.Place(ctx, actor, 2, 3, 3); rev != 0 || !errors.Is(err, identity.ErrUnauthenticated) {
		t.Fatal("rolling the definition reset the independent roster watermark", err)
	}
	setRoster(2, 4, true)
	if rev, err := placement.Place(ctx, actor, 2, 4, 2); rev != 0 || !errors.Is(err, identity.ErrUnauthenticated) {
		t.Fatal("rolling the definition reset the member compare-and-swap", err)
	}
	if rev, err := placement.Place(ctx, actor, 2, 4, 3); rev != 4 || err != nil {
		t.Fatal("new definition and independent roster did not replace older membership", err)
	}
	wantVersion(2, 4)
	t.Log("Game roster placement accepted current independent authority and refused replay after removal")
}
