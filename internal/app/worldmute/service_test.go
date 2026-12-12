package worldmute

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

func testID(raw string) message.ID { id, _ := message.ParseID(raw); return id }

func testRoute(world string) channel.WorldChannelKey {
	tenant, _ := channel.ParseTenantID("tenant")
	realm, _ := channel.ParseWorldID(world)
	room, _ := channel.ParseChannelID("room")
	key, _ := channel.NewWorldChannelKey(tenant, realm, room)
	return key
}

func clockAuthority(t *testing.T) (*Service, Operator, Command, *atomic.Int64) {
	t.Helper()
	stamp := &atomic.Int64{}
	stamp.Store(time.Unix(100000, 0).UnixNano())
	now := func() time.Time { return time.Unix(0, stamp.Load()).UTC() }
	scope := testRoute("current")
	operator := Operator{scope, testID("operator"), now().Add(time.Hour)}
	cmd := Command{Route: scope, Target: testID("player"), Key: testID("first"), Duration: 30 * time.Second}
	s, err := New(Config{Route: scope, Operator: operator.ID, Target: cmd.Target, Timeout: time.Second, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	return s, operator, cmd, stamp
}

func TestExactMuteAuthorityReplayAndExclusiveExpiry(t *testing.T) {
	s, operator, cmd, clock := clockAuthority(t)
	ctx := t.Context()
	for _, wrong := range []Operator{
		{cmd.Route, cmd.Target, operator.ExpiresAt},
		{testRoute("foreign"), operator.ID, operator.ExpiresAt},
		{cmd.Route, operator.ID, time.Unix(0, clock.Load())},
	} {
		if _, err := s.Apply(ctx, wrong, cmd); err != ErrDenied {
			t.Fatal("wrong operator accepted", err)
		}
	}
	foreign := cmd
	foreign.Target = testID("foreign")
	if _, err := s.Apply(ctx, operator, foreign); err != ErrDenied {
		t.Fatal("wrong target accepted", err)
	}
	first, err := s.Apply(ctx, operator, cmd)
	if err != nil || first.Revision != 1 {
		t.Fatal(first, err)
	}
	clock.Add(int64(time.Second))
	if got, err := s.Apply(ctx, operator, cmd); err != nil || got != first || len(s.records) != 1 {
		t.Fatal("retry extended the mute or duplicated audit", got, err)
	}
	altered := cmd
	altered.Duration += time.Second
	if _, err := s.Apply(ctx, operator, altered); err != ErrConflict {
		t.Fatal("changed replay", err)
	}
	altered.Key = testID("stale")
	if _, err := s.Apply(ctx, operator, altered); err != ErrConflict {
		t.Fatal("stale revision", err)
	}
	for _, req := range []struct {
		route  channel.WorldChannelKey
		player message.ID
	}{
		{testRoute("other"), cmd.Target}, {cmd.Route, testID("other-player")},
	} {
		if err := s.CheckPublish(ctx, req.route, req.player); err != nil {
			t.Fatal("mute broadened", err)
		}
	}
	clock.Store(first.Until.UnixNano() - 1)
	if err := s.CheckPublish(ctx, cmd.Route, cmd.Target); err != ErrDenied {
		t.Fatal("not muted just before expiry", err)
	}
	clock.Add(1)
	if err := s.CheckPublish(ctx, cmd.Route, cmd.Target); err != nil {
		t.Fatal("expiry is not exclusive", err)
	}
	clock.Add(-1)
	if err := s.CheckPublish(ctx, cmd.Route, cmd.Target); err != ErrUnavailable {
		t.Fatal("clock rollback revived stale decision", err)
	}
	clock.Add(1)
	expired, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancel()
	if err := s.CheckPublish(expired, cmd.Route, cmd.Target); err != ErrUnavailable {
		t.Fatal("expired deadline accepted", err)
	}
}

func TestMuteBoundedRecordsAndOneConcurrentWinner(t *testing.T) {
	s, operator, cmd, _ := clockAuthority(t)
	ctx := t.Context()
	var wg sync.WaitGroup
	var success atomic.Int32
	for i := range 8 {
		wg.Go(func() {
			probe := cmd
			probe.Key = testID(fmt.Sprintf("racing-%d", i))
			if _, err := s.Apply(ctx, operator, probe); err == nil {
				success.Add(1)
			} else if err != ErrConflict {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if success.Load() != 1 || len(s.records) != 1 || s.state.Revision != 1 {
		t.Fatal("concurrent revision wrote multiple audit events")
	}
	for i := 1; i < 128; i++ {
		cmd.Expected = uint64(i)
		cmd.Key = testID(fmt.Sprintf("next-%d", i))
		if _, err := s.Apply(ctx, operator, cmd); err != nil {
			t.Fatal(err)
		}
	}
	prior := s.state
	cmd.Expected = 128
	cmd.Key = testID("overfull")
	if _, err := s.Apply(ctx, operator, cmd); err != ErrUnavailable || s.state != prior || len(s.records) != 128 {
		t.Fatal("capacity changed active rule or evicted receipts", err)
	}
}
