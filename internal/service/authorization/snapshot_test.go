package authorization

import (
	"context"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestMalformedSnapshotCannotSilentlyRemoveMembershipConstraint(t *testing.T) {
	target := worldChannel(t, "tenant", "world")
	for _, tc := range []struct {
		name   string
		policy Policy
		member bool
		want   error
	}{
		{"unknown-restriction", Policy{Allowed: []Action{Publish}, RequiresMembership: []Action{Action(255)}}, false, ErrUnavailable},
		{"unknown-grant", Policy{Allowed: []Action{Publish, Action(255)}}, true, ErrUnavailable},
		{"duplicate-grant", Policy{Allowed: []Action{Publish, Publish}}, true, ErrUnavailable},
		{"duplicate-restriction", Policy{Allowed: []Action{Publish}, RequiresMembership: []Action{Publish, Publish}}, true, ErrUnavailable},
		{"ungranted-restriction", Policy{Allowed: []Action{Publish}, RequiresMembership: []Action{Subscribe}}, false, ErrUnavailable},
		{"explicit-public", Policy{Allowed: []Action{Publish}}, false, nil},
		{"proper-member-only-denied", Policy{Allowed: []Action{Publish}, RequiresMembership: []Action{Publish}}, false, ErrDenied},
		{"proper-member-only-allowed", Policy{Allowed: []Action{Publish}, RequiresMembership: []Action{Publish}}, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gate, err := New(authorityFunc(func(context.Context, channel.WorldChannelKey) (Snapshot, error) {
				return Snapshot{ActorTenant: target.Tenant(), Channel: target, Member: tc.member, Policy: tc.policy}, nil
			}), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if got := gate.Check(t.Context(), target, Publish); got != tc.want {
				t.Fatalf("Check=%v; want %v", got, tc.want)
			}
		})
	}
}
