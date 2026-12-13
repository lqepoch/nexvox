package centrifuge

import (
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"

	"github.com/lqepoch/nexvox/internal/app/worldruntime"
)

func TestOwnedWorldPositionScopeSelectsOnlyCanonicalAudienceTopics(t *testing.T) {
	owned, foreign := worldKey(t, "world:tenant:game:owned"), worldKey(t, "world:tenant:game:foreign")
	exact, err := worldruntime.AudienceTopic(owned, 1)
	if err != nil {
		t.Fatal(err)
	}
	second, err := worldruntime.AudienceTopic(owned, 2)
	if err != nil {
		t.Fatal(err)
	}
	other, err := worldruntime.AudienceTopic(foreign, 1)
	if err != nil {
		t.Fatal(err)
	}
	cfg := upstream.Config{}
	configureOwnedWorldPositionSync(&cfg, owned)
	if cfg.UseSingleFlight || cfg.ClientPresenceUpdateInterval != 500*time.Millisecond || cfg.ClientChannelPositionCheckDelay != 3*time.Second {
		t.Fatal("the owned-only fixture enabled a process-wide facility or changed the bounded cadence")
	}
	for ch, want := range map[string]bool{
		exact:            true,
		second:           true,
		other:            false,
		exact + ":alias": false,
		"world:owned":    false,
		"":               false,
	} {
		if got := cfg.GetChannelMediumOptions(ch).SharedPositionSync; got != want {
			t.Fatalf("owned shared-position scope mismatch for %q: %t", ch, got)
		}
	}
}
