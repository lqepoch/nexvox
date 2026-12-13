package worldruntime

import (
	"math"
	"strings"
	"testing"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func TestProtectedAudienceTopicCanonicalAndSeparate(t *testing.T) {
	a := strings.Repeat("a", channel.MaxIDBytes)
	tenant, _ := channel.ParseTenantID(a)
	world, _ := channel.ParseWorldID(a)
	room, _ := channel.ParseChannelID(a)
	route, err := channel.NewWorldChannelKey(tenant, world, room)
	if err != nil {
		t.Fatal(err)
	}
	topic, err := AudienceTopic(route, math.MaxUint64)
	if err != nil || len(topic) != MaxAudienceTopicBytes {
		t.Fatal("canonical maximum topic not encoded", err)
	}
	parsed, rev, err := ParseAudienceTopic(topic)
	if err != nil || parsed != route || rev != math.MaxUint64 {
		t.Fatal("canonical maximum topic did not round trip", err)
	}
	for _, bad := range []string{
		"world:t:w:c", "world:t:w:c:r1", "protected:world:t:w:c:r01", "protected:world:t:w:c:r+1",
		"protected:world:t:w:c:r0", "protected:world:t:w:c:r1:extra", "protected:world:t:w:c:r18446744073709551616",
		"protected:world::w:c:r1", "protected:world:t:w:c:r1 ", topic + "0",
	} {
		if _, _, err := ParseAudienceTopic(bad); err == nil {
			t.Fatalf("non-canonical topic accepted %q", bad)
		}
	}
}
