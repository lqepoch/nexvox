package protectedruntime

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestWorldStreamWaitsForFreshAudienceAndFollowsItsOwner(t *testing.T) {
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	room, _ := channel.ParseChannelID("room")
	route, err := channel.NewWorldChannelKey(tenant, world, room)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	release := make(chan struct{})
	entered := make(chan struct{})
	audience, err := worldruntime.StartAudience(ctx, route, func(read context.Context, got channel.WorldChannelKey) (worldruntime.AudienceObservation, error) {
		started := time.Now()
		if got != route {
			return worldruntime.AudienceObservation{}, ErrConfig
		}
		select {
		case <-release:
			return worldruntime.AudienceObservation{Revision: 1, Enabled: true, Started: started}, nil
		case <-read.Done():
			return worldruntime.AudienceObservation{}, read.Err()
		}
	}, worldruntime.AudienceConfig{Refresh: 100 * time.Millisecond, Timeout: 150 * time.Millisecond, Lease: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	finished := startWorldStream(ctx, audience, route, func(life context.Context) error {
		close(entered)
		<-life.Done()
		return life.Err()
	})
	select {
	case <-entered:
		t.Fatal("stream started before a fresh audience observation")
	case <-time.After(120 * time.Millisecond):
		close(release)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-entered:
		cancel()
	case <-ctx.Done():
		t.Fatal("a fresh exact audience did not start the owned stream")
	}
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("the stream lost owner cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("stream did not exit after its owner stopped")
	}
}
