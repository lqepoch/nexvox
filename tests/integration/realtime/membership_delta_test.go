package realtime_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/service/membership"
)

const fixtureMembershipPlayer = "local-player"

type wireMembershipRow struct {
	route    channel.WorldChannelKey
	owner    membership.ServerBinding
	revision uint64
	present  bool
}

// The test owns both scope-local writes and the authoritative subscription read.
// 此测试同时持有作用域内写入与权威订阅读取。
type wireMembershipAuthority struct {
	mu   sync.Mutex
	rows [2]wireMembershipRow
}

func (f *wireMembershipAuthority) ApplyMembership(ctx context.Context, actor membership.ServerBinding, d membership.Delta, next uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	for i := range f.rows {
		r := &f.rows[i]
		if d.Route != r.route {
			continue
		}
		if actor != r.owner {
			return membership.ErrDenied
		}
		if d.Expected != r.revision {
			return membership.ErrStale
		}
		if len(d.Changes) != 1 || d.Changes[0].PlayerID != fixtureMembershipPlayer {
			return membership.ErrInvalid
		}
		r.present, r.revision = d.Changes[0].Present, next
		return nil
	}
	return membership.ErrDenied
}

func (f *wireMembershipAuthority) subscribe(ctx context.Context, subject adapter.Subject, key channel.WorldChannelKey) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	for _, r := range f.rows {
		if r.route == key && r.present && subject.TenantID == key.Tenant().String() && subject.UserID == fixtureMembershipPlayer {
			return nil
		}
	}
	return membership.ErrDenied
}

func TestMembershipDeltaFencesFreshLoopbackSubscriptions(t *testing.T) {
	for _, codec := range sessionCodecs() {
		t.Run(codec.subprotocol, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			routeA, topicA := sessionTopic(t, "tenant-a", "shared")
			routeB, topicB := sessionTopic(t, "tenant-b", "shared")
			state := &wireMembershipAuthority{}
			for i, key := range []channel.WorldChannelKey{routeA, routeB} {
				state.rows[i] = wireMembershipRow{route: key, owner: membership.ServerBinding{
					ServerID: "fixture-server", Tenant: key.Tenant(), World: key.World(), Generation: 1,
				}}
			}
			svc, err := membership.New(state, 1, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			delta := func(key channel.WorldChannelKey, prior uint64, present bool) membership.Delta {
				return membership.Delta{Route: key, Expected: prior, Changes: []membership.Change{{Route: key, PlayerID: fixtureMembershipPlayer, Present: present}}}
			}
			ownerA, ownerB := state.rows[0].owner, state.rows[1].owner
			for _, grant := range []struct {
				actor membership.ServerBinding
				route channel.WorldChannelKey
			}{{ownerA, routeA}, {ownerB, routeB}} {
				if rev, err := svc.Apply(ctx, grant.actor, delta(grant.route, 0, true)); err != nil || rev != 1 {
					t.Fatalf("seed via authority delta: %d %v", rev, err)
				}
			}
			host, endpoint := startSessionHost(ctx, t, adapter.Config{
				Authenticate: func(_ context.Context, token string) (adapter.Subject, error) {
					tenant := ""
					switch token {
					case "synthetic-a":
						tenant = "tenant-a"
					case "synthetic-b":
						tenant = "tenant-b"
					default:
						return adapter.Subject{}, errors.New("unverified fixture")
					}
					return adapter.Subject{TenantID: tenant, UserID: fixtureMembershipPlayer, ExpiresAt: time.Now().Add(time.Minute)}, nil
				},
				AuthorizeSubscribe: state.subscribe,
			})
			a := openParityPeer(ctx, t, endpoint, codec)
			expectSessionConnect(ctx, t, a, "synthetic-a", nil)
			expectSessionSubscribe(ctx, t, a, 2, topicA)
			// A later reply fences native subscription setup before the first offsetless publication.
			// 后续响应确认原生订阅设置完成，然后再发出首条无偏移消息。
			a.expectDenied(ctx, t, &protocol.Command{Id: 3, Subscribe: &protocol.SubscribeRequest{Channel: topicB}})
			before := []byte(`{"phase":"before-removal"}`)
			if err := host.Publish(ctx, routeA, before); err != nil {
				t.Fatal(err)
			}
			a.expectPublication(ctx, t, topicA, before)
			// Close the prior subscription explicitly. Active-session revocation is not tested.
			// 显式关闭旧订阅，不证明已建立会话的自动撤销。
			a.closeNormally(ctx, t)

			if rev, err := svc.Apply(ctx, ownerA, delta(routeA, 1, false)); err != nil || rev != 2 {
				t.Fatalf("removal delta: %d %v", rev, err)
			}
			if _, err := svc.Apply(ctx, ownerA, delta(routeA, 1, true)); err != membership.ErrStale {
				t.Fatalf("stale command restored membership: %v", err)
			}
			retry := openParityPeer(ctx, t, endpoint, codec)
			expectSessionConnect(ctx, t, retry, "synthetic-a", nil)
			retry.expectDenied(ctx, t, &protocol.Command{Id: 2, Subscribe: &protocol.SubscribeRequest{Channel: topicA}})
			retry.expectDenied(ctx, t, &protocol.Command{Id: 3, Subscribe: &protocol.SubscribeRequest{Channel: topicB}})
			retry.closeNormally(ctx, t)

			b := openParityPeer(ctx, t, endpoint, codec)
			expectSessionConnect(ctx, t, b, "synthetic-b", nil)
			expectSessionSubscribe(ctx, t, b, 2, topicB)
			b.expectDenied(ctx, t, &protocol.Command{Id: 3, Subscribe: &protocol.SubscribeRequest{Channel: topicA}})
			after := []byte(`{"phase":"other-tenant-after-removal"}`)
			if err := host.Publish(ctx, routeB, after); err != nil {
				t.Fatal(err)
			}
			b.expectPublication(ctx, t, topicB, after)
			b.closeNormally(ctx, t)
		})
	}
}
