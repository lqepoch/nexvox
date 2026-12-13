package worldruntime

import (
	"context"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestAudienceOwnerNeverReopensOldOrContradictoryRevision(t *testing.T) {
	tenant, _ := channel.ParseTenantID("audience-test")
	world, _ := channel.ParseWorldID("world")
	room, _ := channel.ParseChannelID("room")
	route, err := channel.NewWorldChannelKey(tenant, world, room)
	if err != nil {
		t.Fatal(err)
	}
	sibling, _ := channel.ParseChannelID("sibling")
	other, _ := channel.NewWorldChannelKey(tenant, world, sibling)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	type response struct {
		revision uint64
		enabled  bool
		offset   time.Duration
	}
	requests := make(chan chan response)
	reader := func(call context.Context, got channel.WorldChannelKey) (AudienceObservation, error) {
		if got != route {
			return AudienceObservation{}, channel.ErrInvalidID
		}
		input := make(chan response)
		select {
		case requests <- input:
		case <-call.Done():
			return AudienceObservation{}, call.Err()
		}
		select {
		case next := <-input:
			return AudienceObservation{Revision: next.revision, Enabled: next.enabled, Started: time.Now().Add(next.offset)}, nil
		case <-call.Done():
			return AudienceObservation{}, call.Err()
		}
	}
	owner, err := StartAudience(ctx, route, reader, AudienceConfig{100 * time.Millisecond, 250 * time.Millisecond, time.Second})
	if err != nil {
		t.Fatal(err)
	}
	request := func() chan response {
		t.Helper()
		select {
		case input := <-requests:
			return input
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return nil
		}
	}
	input := request()
	check := func(rev uint64, enabled bool, offset time.Duration, want uint64) {
		t.Helper()
		select {
		case input <- response{rev, enabled, offset}:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		input = request()
		if got := owner.Revision(route); got != want || owner.Revision(other) != 0 {
			t.Fatalf("current revision is %d, want %d; sibling must remain closed", got, want)
		}
	}
	check(2, true, 0, 2)
	first := owner.Continuity(route)
	check(2, true, 0, 2)
	if first.Revision() != 2 || !first.Current() || owner.Continuity(route) != first {
		t.Fatal("an uninterrupted observation unexpectedly invalidated its witness")
	}
	check(2, true, time.Second, 0)
	check(2, true, 0, 2)
	reopened := owner.Continuity(route)
	if first.Current() || first == reopened || !reopened.Current() || reopened.Revision() != 2 {
		t.Fatal("reacquiring the same viewer revision after an outage restored an older witness")
	}
	check(3, false, 0, 0)
	if reopened.Current() || owner.Continuity(other).Revision() != 0 {
		t.Fatal("a changed or foreign audience left a usable witness")
	}
	check(2, true, 0, 0)
	check(4, true, 0, 4)
	check(4, false, 0, 0)
	check(4, true, 0, 0)
	check(5, true, time.Second, 0)
	check(5, true, 0, 5)
	cancel()
	if owner.Revision(route) != 0 {
		t.Fatal("canceled owner left delivery permission mounted")
	}
	select {
	case <-owner.Done():
	case <-time.After(time.Second):
		t.Fatal("serial audience reader did not exit")
	}
}
