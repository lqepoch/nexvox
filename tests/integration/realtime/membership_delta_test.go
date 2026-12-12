package realtime_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/lqepoch/nexvox/internal/app/membershipdelta"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/observability/logging"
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
			var captured bytes.Buffer
			logger, err := logging.New(logging.Config{Level: logging.Full}, &captured)
			if err != nil {
				t.Fatal(err)
			}
			pump, err := logging.NewPump(logger, 4)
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
			core, err := membership.New(state, 1, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			svc, err := membershipdelta.New(core, pump)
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
			if _, err := svc.Apply(ctx, ownerB, delta(routeA, 2, true)); err != membership.ErrDenied {
				t.Fatalf("foreign server changed membership: %v", err)
			}
			canceled, stop := context.WithCancel(ctx)
			stop()
			if _, err := svc.Apply(canceled, ownerA, delta(routeA, 2, true)); err != membership.ErrUnconfirmed {
				t.Fatalf("canceled server changed membership: %v", err)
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
			if err := pump.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			assertMembershipDiagnostics(t, captured.Bytes(), pump.Stats())
		})
	}
}

func assertMembershipDiagnostics(t *testing.T, data []byte, stats logging.PumpStats) {
	t.Helper()
	lines := bytes.Split(data, []byte{'\n'})
	if stats != (logging.PumpStats{}) || len(lines) != 4 || len(lines[3]) != 0 {
		t.Fatalf("expected three confirmed diagnostics and no drops: count=%d stats=%#v", len(lines)-1, stats)
	}
	for i, line := range lines[:3] {
		var record map[string]string
		if err := json.Unmarshal(line, &record); err != nil || len(line)+1 > logging.MaxRecordBytes {
			t.Fatalf("invalid diagnostic frame %d", i)
		}
		at, err := time.Parse(time.RFC3339Nano, record["time"])
		if err != nil || at.Location() != time.UTC || len(record) != 4 ||
			record["component"] != "channel" || record["event"] != "work_completed" || record["severity"] != "info" {
			t.Fatalf("non-allowlisted membership metadata in frame %d", i)
		}
	}
}
