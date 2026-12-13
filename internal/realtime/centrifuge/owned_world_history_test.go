package centrifuge

import (
	"testing"

	upstream "github.com/centrifugal/centrifuge"
)

func TestOwnedWorldHistoryDoesNotSilentlyCrossABrokerGap(t *testing.T) {
	from := upstream.StreamPosition{Offset: 19, Epoch: "owned"}
	for _, tc := range []struct {
		name string
		top  upstream.StreamPosition
		rows []*upstream.Publication
		want bool
	}{
		{"exact bounded prefix", upstream.StreamPosition{Offset: 22, Epoch: "owned"}, []*upstream.Publication{{Offset: 20}, {Offset: 21}}, true},
		{"at stream top", from, nil, true},
		{"epoch changed", upstream.StreamPosition{Offset: 22, Epoch: "new"}, []*upstream.Publication{{Offset: 20}, {Offset: 21}}, false},
		{"first publication trimmed", upstream.StreamPosition{Offset: 22, Epoch: "owned"}, []*upstream.Publication{{Offset: 21}, {Offset: 22}}, false},
		{"empty but beyond cursor", upstream.StreamPosition{Offset: 22, Epoch: "owned"}, nil, false},
		{"gap inside page", upstream.StreamPosition{Offset: 22, Epoch: "owned"}, []*upstream.Publication{{Offset: 20}, {Offset: 22}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := upstream.HistoryResult{StreamPosition: tc.top, Publications: tc.rows}
			if got := ownedHistoryContiguous(result, from, 2); got != tc.want {
				t.Fatalf("continuity = %v, want %v", got, tc.want)
			}
		})
	}
}
