package centrifuge

import (
	"context"
	"testing"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

func TestManagedBrokerRejectsIncompleteOrMixedProtectedGraph(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*ProtectedWorldConfig)
	}{
		{"no audience", func(*ProtectedWorldConfig) {}},
		{"zero managed attachment", func(c *ProtectedWorldConfig) { c.Audience = &worldruntime.AudienceOwner{} }},
		{"local broker mixed in", func(c *ProtectedWorldConfig) {
			c.Audience, c.LocalBroker = &worldruntime.AudienceOwner{}, &valkey.ProtectedLoopback{}
		}},
		{"local group mixed in", func(c *ProtectedWorldConfig) {
			c.Audience, c.OwnedGroup = &worldruntime.AudienceOwner{}, &OwnedGroup{}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := ProtectedWorldConfig{
				ManagedGatewayBroker: &valkey.ProtectedManagedGateway{},
				Admit:                func() (context.Context, func(), bool) { return nil, nil, false },
				Bind: func(context.Context, string) (identity.SessionReference, error) {
					return identity.SessionReference{}, identity.ErrUnavailable
				},
				Authorize: func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error {
					return identity.ErrUnavailable
				},
			}
			tc.edit(&p)
			if a, err := New(Config{ProtectedWorld: &p}); a != nil || err == nil {
				t.Fatal("invalid managed gateway fell back to another broker")
			}
		})
	}
}
