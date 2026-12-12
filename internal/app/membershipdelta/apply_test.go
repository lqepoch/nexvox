package membershipdelta

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/observability/logging"
	"github.com/lqepoch/nexvox/internal/service/membership"
)

type commitFunc func(context.Context, membership.ServerBinding, membership.Delta, uint64) error

func (f commitFunc) ApplyMembership(ctx context.Context, actor membership.ServerBinding, d membership.Delta, next uint64) error {
	return f(ctx, actor, d, next)
}

func testBinding(t *testing.T) (membership.ServerBinding, membership.Delta) {
	t.Helper()
	tenant, e1 := channel.ParseTenantID("tenant-fixture")
	world, e2 := channel.ParseWorldID("world-fixture")
	id, e3 := channel.ParseChannelID("route-fixture")
	route, e4 := channel.NewWorldChannelKey(tenant, world, id)
	if err := errors.Join(e1, e2, e3, e4); err != nil {
		t.Fatal(err)
	}
	return membership.ServerBinding{ServerID: "server-fixture", Tenant: tenant, World: world, Generation: 1},
		membership.Delta{Route: route, Changes: []membership.Change{{Route: route, PlayerID: "player-fixture", Present: true}}}
}

func TestApplicationDoesNotChangeMembershipOutcome(t *testing.T) {
	for _, tt := range []struct {
		name     string
		level    logging.Level
		failure  error
		doPanic  bool
		want     error
		filtered uint64
	}{
		{"off", logging.Off, nil, false, nil, 1},
		{"unconfirmed", logging.Full, errors.New("synthetic commit error"), false, membership.ErrUnconfirmed, 0},
		{"panic", logging.Full, nil, true, nil, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			actor, delta := testBinding(t)
			var out bytes.Buffer
			log, err := logging.New(logging.Config{Level: tt.level}, &out)
			if err != nil {
				t.Fatal(err)
			}
			pump, err := logging.NewPump(log, 1)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				stop, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				if err := pump.Shutdown(stop); err != nil {
					t.Error(err)
				}
			})
			calls := 0
			core, err := membership.New(commitFunc(func(_ context.Context, a membership.ServerBinding, d membership.Delta, next uint64) error {
				calls++
				if a != actor || d.Route != delta.Route || next != 1 {
					t.Fatal("invalid core call")
				}
				if tt.doPanic {
					panic("synthetic commit panic")
				}
				return tt.failure
			}), 1, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			app, err := New(core, pump)
			if err != nil {
				t.Fatal(err)
			}
			if tt.doPanic {
				func() {
					defer func() {
						if got := recover(); got != "synthetic commit panic" {
							t.Errorf("panic changed: %v", got)
						}
					}()
					_, _ = app.Apply(t.Context(), actor, delta)
				}()
			} else {
				wantRevision := uint64(0)
				if tt.want == nil {
					wantRevision = 1
				}
				if revision, err := app.Apply(t.Context(), actor, delta); revision != wantRevision || err != tt.want {
					t.Fatalf("outcome changed: %d, %v", revision, err)
				}
			}
			stop, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := pump.Shutdown(stop); err != nil {
				t.Fatal(err)
			}
			if calls != 1 || out.Len() != 0 || pump.Stats() != (logging.PumpStats{Filtered: tt.filtered}) {
				t.Fatal("unexpected retry, diagnostic or drop")
			}
		})
	}
}
