package main

import "testing"

func TestTwoPhaseLogicalChurnAndReshard(t *testing.T) {
	r, err := simulateChurn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if r.LogicalUsers != 50000 || r.NetworkConnections != 0 || r.Channels != 257 || r.PublicationsPerPhase != 286 ||
		r.UsersMoved != 40000 || r.RetainedHotUsersMoved != 22012 || r.HotLeft != 2500 || r.HotJoined != 2500 {
		t.Fatalf("wrong population or migration: %+v", r)
	}
	for _, p := range []phaseReport{r.Before, r.After} {
		if p.Expected != 950000 || p.Observed != 950000 || p.HotDeliveries != 900000 || p.Missing != 0 || p.Duplicate != 0 ||
			p.StaleEpoch != 0 || p.WrongShard != 0 || p.RemovedMember != 0 || p.WrongScope != 0 {
			t.Fatal(p)
		}
	}
	if r.Before.Shards != 16 || r.After.Shards != 20 || r.Before.Epoch != 1 || r.After.Epoch != 2 {
		t.Fatal("wrong epoch or shard count")
	}
}

func TestChurnOracleSeparatesStaleEpochMemberShardAndAccounting(t *testing.T) {
	static, err := constructRouting(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	before, err := projectChurn(t.Context(), static, oldEpoch)
	if err != nil {
		t.Fatal(err)
	}
	const retainedSameShard = 2640
	var stale routedPeer
	for _, p := range before.buckets[0][before.hot] {
		if p.id == retainedSameShard {
			stale = p
			break
		}
	}
	if stale.id != retainedSameShard || stale.epoch != oldEpoch {
		t.Fatal("missing original route fixture")
	}
	for name, want := range map[string][6]int{
		"old epoch":          {30, 0, 30, 0, 0, 0},
		"removed same shard": {30, 0, 0, 0, 30, 0},
		"foreign same shard": {30, 0, 0, 0, 0, 30},
		"wrong shard":        {30, 0, 0, 30, 0, 0},
		"drop":               {30, 0, 0, 0, 0, 0},
		"duplicate":          {0, 30, 0, 0, 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			after, err := projectChurn(t.Context(), static, newEpoch)
			if err != nil {
				t.Fatal(err)
			}
			audience := after.buckets[0][after.hot]
			slot := -1
			for i, p := range audience {
				if p.id == retainedSameShard {
					slot = i
					break
				}
			}
			if slot < 0 {
				t.Fatal("missing same-shard retained member")
			}
			keep := audience[slot]
			switch name {
			case "old epoch":
				audience[slot] = stale
			case "removed same shard":
				audience[slot] = routedPeer{0, newEpoch}
			case "foreign same shard":
				audience[slot] = routedPeer{35000, newEpoch}
			case "wrong shard":
				after.buckets[1][after.hot] = append(after.buckets[1][after.hot], keep)
				after.buckets[0][after.hot] = append(audience[:slot:slot], audience[slot+1:]...)
			case "drop":
				after.buckets[0][after.hot] = append(audience[:slot:slot], audience[slot+1:]...)
			case "duplicate":
				after.buckets[0][after.hot] = append(audience, keep)
			}
			r, err := reconcileChurn(t.Context(), after, newEpoch)
			got := [6]int{r.Missing, r.Duplicate, r.StaleEpoch, r.WrongShard, r.RemovedMember, r.WrongScope}
			if err == nil || got != want {
				t.Fatalf("fault not exactly detected: got %v expected %v (err %v)", got, want, err)
			}
		})
	}
}
