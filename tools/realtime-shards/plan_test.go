package shards

import "testing"

func TestLayoutChecksSeparateAndAggregateBudgets(t *testing.T) {
	got, err := makeLayout(smoke, 60, 160)
	if err != nil {
		t.Fatal(err)
	}
	if got.totalPeers != 16 || got.expected != 80 || got.serverFDs != 54 || got.workerFDs != 40 || got.aggregateFDs != 134 {
		t.Fatalf("unexpected descriptor layout: %+v", got)
	}
	for _, spec := range []struct {
		p              profile
		fds, aggregate uint64
	}{
		{smoke, 53, 160}, {smoke, 60, 133}, {smoke, 60, 0},
		{profile{1, 8, 1, 5, 10}, 512, 512}, {profile{4, 251, 1, 5, 10}, 512, 512},
		{profile{2, 8, 1, 64, 5}, 512, 512}, {profile{2, 8, 9, 10, 30}, 512, 512},
	} {
		if _, err := makeLayout(spec.p, spec.fds, spec.aggregate); err == nil {
			t.Errorf("invalid plan accepted: %+v", spec)
		}
	}
}

func TestProfileRoomAccounting(t *testing.T) {
	spec, err := parseProfile("4,250,4,8,32")
	if err != nil {
		t.Fatal(err)
	}
	p, err := makeLayout(spec, 16384, aggregateFDBudget)
	if err != nil {
		t.Fatal(err)
	}
	if p.totalPeers != 1000 || p.expected != 8000 || p.publishes != 128 ||
		p.serverFDs != 1044 || p.workerFDs != 282 || p.aggregateFDs != 2172 ||
		peersInRoom(250, 4, 0) != 63 || peersInRoom(250, 4, 3) != 62 {
		t.Fatalf("bad sharded plan: %+v", p)
	}
	for _, invalid := range []string{" ", "2,0,1,2,5", "2,128,4,8", "02,1,1,1,2", "2,1,1,1,-1"} {
		if _, err := parseProfile(invalid); err == nil {
			t.Errorf("invalid profile accepted: %q", invalid)
		}
	}
}
