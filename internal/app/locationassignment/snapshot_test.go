package locationassignment

import (
	"context"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestSnapshotRejectsOtherPlayersAndStaleTime(t *testing.T) {
	cfg, _, _, player, now := setup(t)
	cfg.Proximity = Authority{}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	expect := func(ctx context.Context, actor Player, want Current, wantErr error) {
		t.Helper()
		got, err := s.Snapshot(ctx, actor)
		if err != wantErr || got != want {
			t.Fatalf("snapshot (%+v, %v), want (%+v, %v)", got, err, want, wantErr)
		}
	}
	expect(t.Context(), player, Current{Map: CurrentSlot{Enabled: true}}, nil)
	foreign := player
	foreign.Account = "other"
	expect(t.Context(), foreign, Current{}, ErrDenied)
	foreign = player
	foreign.Scope = channel.ChannelScope{}
	expect(t.Context(), foreign, Current{}, ErrDenied)
	foreign = player
	foreign.ExpiresAt = *now
	expect(t.Context(), foreign, Current{}, ErrDenied)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	expect(ctx, player, Current{}, ErrUnavailable)
	*now = now.Add(-time.Second)
	expect(t.Context(), player, Current{}, ErrUnavailable)
}
