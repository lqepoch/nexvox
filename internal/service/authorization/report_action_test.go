package authorization

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestReportActionKeepsPriorNumberingAndRequiresExplicitGrant(t *testing.T) {
	legacy := []Action{Subscribe, Publish, History, Presence, Recover, Admin, Broadcast}
	for i, a := range legacy {
		if a != Action(i+1) {
			t.Fatalf("legacy action numbering shifted: %d", a)
		}
	}
	all := append(append([]Action{}, legacy...), Report)
	if mask, ok := actionSet(all); !ok || Report != 8 || mask != 255 || actionBit(Report) != 128 {
		t.Fatalf("report action doesn't fit the existing eight-bit mask: %d %t", mask, ok)
	}
	key := worldChannel(t, "tenant-a", "world")
	foreign := worldChannel(t, "tenant-b", "world")
	for _, tc := range []struct {
		name        string
		actorTenant channel.TenantID
		policy      Policy
		member      bool
		err, want   error
	}{
		{"legacy grants only", key.Tenant(), Policy{Allowed: legacy}, true, nil, ErrDenied},
		{"explicit subscribe and history", key.Tenant(), Policy{Allowed: []Action{Subscribe, History}}, true, nil, ErrDenied},
		{"explicit report", key.Tenant(), Policy{Allowed: []Action{Report}}, false, nil, nil},
		{"report membership missing", key.Tenant(), Policy{Allowed: all, RequiresMembership: []Action{Report}}, false, nil, ErrDenied},
		{"report membership present", key.Tenant(), Policy{Allowed: all, RequiresMembership: []Action{Report}}, true, nil, nil},
		{"session authority unavailable", key.Tenant(), Policy{Allowed: []Action{Report}}, true, errors.New("private fixture session error"), ErrUnavailable},
		{"session identity missing", channel.TenantID{}, Policy{Allowed: []Action{Report}}, true, nil, ErrDenied},
		{"foreign actor", foreign.Tenant(), Policy{Allowed: []Action{Report}}, true, nil, ErrDenied},
		{"wrong route", key.Tenant(), Policy{Allowed: []Action{Report}}, true, nil, ErrDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			route := key
			if tc.name == "wrong route" {
				route = worldChannel(t, "tenant-a", "other-world")
			}
			checked := 0
			g, err := New(authorityFunc(func(_ context.Context, scope channel.WorldChannelKey) (Snapshot, error) {
				checked++
				if scope != key {
					t.Fatal("wrong target reached authority")
				}
				return Snapshot{ActorTenant: tc.actorTenant, Channel: route, Member: tc.member, Policy: tc.policy}, tc.err
			}), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if got := g.Check(t.Context(), key, Report); got != tc.want || checked != 1 {
				t.Fatalf("report decision=%v, calls=%d; want %v", got, checked, tc.want)
			}
			for _, action := range []Action{0, Report + 1, 255} {
				if got := g.Check(t.Context(), key, action); got != ErrDenied || checked != 1 {
					t.Fatalf("unrecognized action %d reached authority or was allowed: %v", action, got)
				}
			}
		})
	}
}
