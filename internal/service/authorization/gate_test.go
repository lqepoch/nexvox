package authorization

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

type authorityFunc func(context.Context, channel.WorldChannelKey) (Snapshot, error)

func (f authorityFunc) Resolve(ctx context.Context, key channel.WorldChannelKey) (Snapshot, error) {
	return f(ctx, key)
}

func worldChannel(t *testing.T, a, b string) channel.WorldChannelKey {
	t.Helper()
	tenant, err := channel.ParseTenantID(a)
	if err != nil {
		t.Fatal(err)
	}
	world, err := channel.ParseWorldID(b)
	if err != nil {
		t.Fatal(err)
	}
	id, err := channel.ParseChannelID("chat")
	if err != nil {
		t.Fatal(err)
	}
	key, err := channel.NewWorldChannelKey(tenant, world, id)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestGate(t *testing.T) {
	target := worldChannel(t, "tenant-a", "world-a")
	otherTenant := worldChannel(t, "tenant-b", "world-a")
	otherWorld := worldChannel(t, "tenant-a", "world-b")
	facts := Snapshot{
		ActorTenant: target.Tenant(),
		Channel:     target,
		Member:      true,
		Policy:      Policy{Allowed: []Action{Subscribe, Publish}, RequiresMembership: []Action{Publish}},
	}
	// Tenant, exact scope, and action checks are required independently.
	// 租户、确切作用域和操作类型均须单独校验。
	for _, tc := range []struct {
		name   string
		key    channel.WorldChannelKey
		action Action
		mutate func(*Snapshot)
		err    error
		want   error
		call   bool
	}{
		{"member publish", target, Publish, nil, nil, nil, true},
		{"public subscribe", target, Subscribe, func(s *Snapshot) { s.Member = false }, nil, nil, true},
		{"nonmember publish", target, Publish, func(s *Snapshot) { s.Member = false }, nil, ErrDenied, true},
		{"missing policy", target, Publish, func(s *Snapshot) { s.Policy = Policy{} }, nil, ErrDenied, true},
		{"actor in another tenant", target, Publish, func(s *Snapshot) { s.ActorTenant = otherTenant.Tenant() }, nil, ErrDenied, true},
		{"no authenticated tenant", target, Publish, func(s *Snapshot) { s.ActorTenant = channel.TenantID{} }, nil, ErrDenied, true},
		{"different world policy", target, Publish, func(s *Snapshot) { s.Channel = otherWorld }, nil, ErrDenied, true},
		{"different tenant policy", target, Publish, func(s *Snapshot) { s.Channel = otherTenant }, nil, ErrDenied, true},
		{"missing explicit history grant", target, History, nil, nil, ErrDenied, true},
		{"missing explicit recovery grant", target, Recover, nil, nil, ErrDenied, true},
		{"missing explicit presence grant", target, Presence, nil, nil, ErrDenied, true},
		{"missing explicit broadcast grant", target, Broadcast, nil, nil, ErrDenied, true},
		{"missing explicit admin grant", target, Admin, nil, nil, ErrDenied, true},
		{"unset action", target, 0, nil, nil, ErrDenied, false},
		{"unknown action", target, 255, nil, nil, ErrDenied, false},
		{"invalid key", channel.WorldChannelKey{}, Publish, nil, nil, ErrDenied, false},
		{"unavailable source", target, Publish, nil, errors.New("private details"), ErrUnavailable, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := facts
			if tc.mutate != nil {
				tc.mutate(&s)
			}
			called := false
			gate, err := New(authorityFunc(func(_ context.Context, key channel.WorldChannelKey) (Snapshot, error) {
				called = true
				if key != tc.key {
					t.Fatalf("Resolve scope = %v; want %v", key, tc.key)
				}
				return s, tc.err
			}), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if got := gate.Check(t.Context(), tc.key, tc.action); !errors.Is(got, tc.want) || called != tc.call {
				t.Fatalf("Check returned %v and called=%t; want %v and called=%t", got, called, tc.want, tc.call)
			}
		})
	}
}

func TestGateBoundedContext(t *testing.T) {
	key := worldChannel(t, "tenant-a", "world-a")
	grant := Snapshot{ActorTenant: key.Tenant(), Channel: key, Member: true, Policy: Policy{Allowed: []Action{Publish}}}
	t.Run("already canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		gate, err := New(authorityFunc(func(context.Context, channel.WorldChannelKey) (Snapshot, error) {
			t.Fatal("canceled check reached the authority")
			return Snapshot{}, nil
		}), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if err := gate.Check(ctx, key, Publish); !errors.Is(err, ErrUnavailable) || !errors.Is(err, context.Canceled) {
			t.Fatalf("Check = %v; want unavailable and canceled", err)
		}
	})
	t.Run("deadline during resolve", func(t *testing.T) {
		gate, err := New(authorityFunc(func(ctx context.Context, _ channel.WorldChannelKey) (Snapshot, error) {
			if _, ok := ctx.Deadline(); !ok {
				t.Fatal("authority received no deadline")
			}
			<-ctx.Done()
			// Even a grant returned after timeout cannot be accepted.
			// 即使权威来源在超时后返回授权，校验也不能放行。
			return grant, nil
		}), 20*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		if err := gate.Check(t.Context(), key, Publish); !errors.Is(err, ErrUnavailable) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Check = %v; want unavailable and deadline exceeded", err)
		}
	})
}

func TestUnconfiguredGateDenies(t *testing.T) {
	key := worldChannel(t, "tenant-a", "world-a")
	if _, err := New(nil, time.Second); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("New = %v; want unavailable", err)
	}
	if err := (Gate{}).Check(t.Context(), key, Subscribe); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Check = %v; want unavailable", err)
	}
}
