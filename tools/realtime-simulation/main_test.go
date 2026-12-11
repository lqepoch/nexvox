package main

import (
	"context"
	"errors"
	"testing"
)

func TestFixedFiftyThousandLogicalUsers(t *testing.T) {
	r, err := run(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if r.LogicalUsers != 50000 || r.ActualSockets != 0 || r.Tenants != 4 || r.Shards != 16 || r.Channels != 257 ||
		r.HotSubscribers != 30000 || r.HotObserved != 900000 || r.Observed != 950000 || r.Expected != 950000 ||
		r.Missing != 0 || r.Duplicates != 0 || r.WrongScope != 0 || r.ShardFanouts != 4576 || r.LogicalDeliveryBytes != 243200000 {
		t.Fatalf("unexpected simulation report: %+v", r)
	}
	for _, n := range r.UsersPerShard {
		if n != 3125 {
			t.Fatalf("wrong shard population: %v", r.UsersPerShard)
		}
	}
}

func TestSimulationRejectsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	result, err := run(ctx)
	if !errors.Is(err, context.Canceled) || result.ActualSockets != 0 || result.Observed != 0 {
		t.Fatal(result, err)
	}
}

func TestIndependentReferenceDetectsMembershipAndAccountingFaults(t *testing.T) {
	const sameShardForeign = 35008
	for _, tc := range []struct {
		name                         string
		change                       func([]int) []int
		missing, duplicates, foreign int
	}{
		{"foreign substitution", func(ids []int) []int { ids[0] = sameShardForeign; return ids }, 30, 0, 30},
		{"missing subscriber", func(ids []int) []int { return ids[1:] }, 30, 0, 0},
		{"duplicate subscriber", func(ids []int) []int { return append(ids, ids[0]) }, 0, 30, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topology, err := constructRouting(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			audience := topology.buckets[0][topology.hot]
			if len(audience) == 0 || audience[0] != 0 || sameShardForeign%shards != 0 {
				t.Fatal("invalid independent fault fixture")
			}
			topology.buckets[0][topology.hot] = tc.change(audience)
			result, err := reconcileRouting(t.Context(), topology)
			if err == nil || result.Missing != tc.missing || result.Duplicates != tc.duplicates || result.WrongScope != tc.foreign {
				t.Fatalf("injected fault was not exactly detected: %+v, %v", result, err)
			}
		})
	}
}
