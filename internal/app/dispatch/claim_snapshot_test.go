package dispatch

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
)

func TestRunOnceDoesNotPublishAClaimWithMismatchedPublicationSnapshot(t *testing.T) {
	for _, test := range []string{"same-tenant-route", "body", "expiry", "same-instant-expiry", "wrong-worker"} {
		t.Run(test, func(t *testing.T) {
			store, route, config, _ := fixture(t, 1, 2)
			id := appendMessage(t, store, route, "original", "original body")
			f := fakeOutbox{Repository: store, claim: func(ctx context.Context, tenant channel.TenantID, owner string, limit int, lease time.Duration) ([]memory.Claim, error) {
				if test == "wrong-worker" {
					owner = "other-worker"
				}
				claims, err := store.ClaimDue(ctx, tenant, owner, limit, lease)
				if err != nil || len(claims) != 1 {
					return claims, err
				}
				switch test {
				case "same-tenant-route":
					room, err := channel.ParseChannelID("other")
					if err != nil {
						t.Fatal(err)
					}
					claims[0].Entry.Route, err = channel.NewWorldChannelKey(route.Tenant(), route.World(), room)
					if err != nil {
						t.Fatal(err)
					}
				case "body":
					claims[0].Entry.Envelope = env(t, id.String(), "wrong body", claims[0].Entry.Envelope.AcceptedAt())
				case "expiry":
					claims[0].ExpiresAt = claims[0].ExpiresAt.Add(time.Second)
				case "same-instant-expiry":
					original := claims[0].ExpiresAt
					replacement := original.In(time.FixedZone("synthetic-other-representation", 30*60))
					if !replacement.Equal(original) || replacement == original {
						t.Fatal("fixture did not change only exact time representation")
					}
					claims[0].ExpiresAt = replacement
				}
				return claims, nil
			}}
			published := 0
			dispatcher := mustNew(t, f, publishFunc(func(context.Context, channel.WorldChannelKey, []byte) error { published++; return nil }), config)
			if got, err := dispatcher.RunOnce(t.Context()); got != (Stats{}) || !errors.Is(err, ErrClaim) || published != 0 {
				t.Fatalf("mismatched claim crossed publishing boundary: stats=%+v, calls=%d, error=%v", got, published, err)
			}
			assertState(t, store, route, id, memory.Leased)
		})
	}
}
