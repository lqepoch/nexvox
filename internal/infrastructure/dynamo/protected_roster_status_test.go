package dynamo

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type noRosterStatusLookup struct{ t *testing.T }

func (p noRosterStatusLookup) TransactGetItems(context.Context, *dynamodb.TransactGetItemsInput, ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error) {
	p.t.Fatal("foreign or invalid requester caused a storage read")
	return nil, nil
}

func TestRosterStatusRejectsForeignScopeAndRepeatedTargetsBeforeARead(t *testing.T) {
	home, _ := channel.ParseWorldRoutingKey(channel.KindEvent, "local-tenant", "local-world", "known-event")
	foreign, _ := channel.ParseWorldRoutingKey(channel.KindEvent, "foreign-tenant", "local-world", "known-event")
	otherWorld, _ := channel.ParseWorldRoutingKey(channel.KindEvent, "local-tenant", "another-world", "known-event")
	account, _ := identity.ParseUserID("local-player")
	peer, _ := identity.ParseUserID("locally-known-peer")
	character, _ := message.ParseID("local-character")
	actor := identity.ProtectedActor{Tenant: home.Scope().Tenant(), World: home.Scope().World(), Account: account,
		Character: character, Generation: 1, Revision: 1}
	reader, err := NewProtectedGroupSubscription("status-authority", noRosterStatusLookup{t})
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []channel.RoutingKey{foreign, otherWorld} {
		if _, err := reader.StatusRoster(t.Context(), actor, target, []identity.UserID{peer}); !errors.Is(err, identity.ErrUnauthenticated) {
			t.Fatal("visitor scope was not concealed")
		}
	}
	if _, err := reader.StatusRoster(t.Context(), actor, home, []identity.UserID{peer, peer}); !errors.Is(err, identity.ErrUnauthenticated) {
		t.Fatal("duplicate targets were accepted")
	}
}
