package dynamo

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

func TestOwnedReadReferenceRejectsExpiryClockRollbackAndOtherProcess(t *testing.T) {
	route := &AuthoritativePrivateRoute{}
	first, err := NewOwnedPrivateMarkerReferences(route)
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewOwnedPrivateMarkerReferences(route)
	if err != nil {
		t.Fatal(err)
	}
	ref, _ := privatepolicy.ParsePeerReference("owned-only")
	now := time.Now()
	verifiedFixture := func(issued, until time.Time) string {
		var data [privateMarkerBytes]byte
		binary.BigEndian.PutUint64(data[0:8], uint64(issued.UnixNano()))
		binary.BigEndian.PutUint64(data[8:16], uint64(until.UnixNano()))
		binary.BigEndian.PutUint64(data[16:24], 1)
		return base64.RawURLEncoding.EncodeToString(first.cipher.Seal(nil, nil, data[:], []byte(privateMarkerAAD)))
	}
	for _, tc := range []struct {
		owner *OwnedPrivateMarkerReferences
		wire  string
	}{
		{first, verifiedFixture(now.Add(-3*time.Second), now.Add(-time.Second))},
		{first, verifiedFixture(now.Add(time.Second), now.Add(2*time.Second))},
		{first, verifiedFixture(now.Add(-time.Second), now.Add(privateMarkerMaxAge))},
		{second, verifiedFixture(now.Add(-time.Second), now.Add(time.Second))},
	} {
		if err := tc.owner.Acknowledge(t.Context(), identity.SessionReference{}, ref, tc.wire); !errors.Is(err, privatemessage.ErrDenied) {
			t.Fatal("invalid time window or restarted owner accepted the read reference")
		}
	}
}
