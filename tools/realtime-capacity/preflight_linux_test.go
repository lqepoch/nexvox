//go:build linux

package main

import (
	"strings"
	"testing"
)

func l2() (plan, budget) {
	return plan{10000, 8, 256, 32, 128, 4096, 4500},
		budget{FDSoft: 16384, FDSystemFree: 50000, MemoryHost: 8192 * mib, MemoryCgroup: 8192 * mib, CPUMilli: 8000, Ports: 28232, PIDFree: 256,
			FDSoftKnown: true, FDSystemKnown: true, MemoryHostKnown: true, MemoryCgroupKnown: true, CPUQuotaKnown: true, PortsKnown: true, PIDKnown: true}
}

func TestEstimateChargesBothEndsAndHeadroom(t *testing.T) {
	p, b := l2()
	r := calculate(p, b)
	if r.Status != "estimate-fits-not-authorized" || r.CoordinatorFD != 10096 || r.MaxWorkerFD != 1282 || r.AggregateFD != 20352 ||
		r.SocketPorts != 14096 || r.MemoryBytes != (384*mib+10000*256*1024) || r.Tasks != 160 {
		t.Fatalf("%+v", r)
	}
	b.FDSoft = 8000
	b.FDSystemFree = 21000
	b.MemoryCgroup = 256 * mib
	b.CPUMilli = 5000
	b.Ports = 15000
	b.PIDFree = 200
	r = calculate(p, b)
	if r.Status != "blocked" || len(r.Reasons) != 6 {
		t.Fatalf("%+v", r)
	}
	for _, reason := range r.Reasons {
		if !strings.Contains(reason, "insufficient headroom") {
			t.Fatal(reason)
		}
	}
}

func TestUnknownAndInvalidAreBlocked(t *testing.T) {
	p, b := l2()
	b.MemoryCgroupKnown = false
	r := calculate(p, b)
	if r.Status != "blocked" || len(r.Reasons) != 1 || !strings.Contains(r.Reasons[0], "unavailable") {
		t.Fatalf("%+v", r)
	}
	p.Workers = 0
	if r = calculate(p, b); r.Status != "blocked" || len(r.Reasons) != 1 || !strings.Contains(r.Reasons[0], "invalid") {
		t.Fatalf("%+v", r)
	}
	p, b = l2()
	p.PerPeerKiB = 0
	if r = calculate(p, b); r.Status != "blocked" {
		t.Fatalf("%+v", r)
	}
	p, b = l2()
	p.Peers = 10001
	if r = calculate(p, b); r.Status != "blocked" {
		t.Fatalf("%+v", r)
	}
}

func TestKernelSourceParsing(t *testing.T) {
	if v, ok := headroom([]string{"42"}, []string{"44"}); !ok || v != 0 {
		t.Fatal(v, ok)
	}
	if v, ok := headroom([]string{"max"}, []string{"3"}); !ok || v < 1000 {
		t.Fatal(v, ok)
	}
	if _, ok := headroom([]string{"invalid"}, []string{"3"}); ok {
		t.Fatal("invented headroom")
	}
	if got, ok := usablePorts(10, 20, "1-3,8-11,13,18-21"); !ok || got != 5 {
		t.Fatal(got, ok)
	}
	if _, ok := usablePorts(10, 20, "18-21,20-22"); ok {
		t.Fatal("overlapping ranges accepted")
	}
	if _, ok := usablePorts(10, 20, "65536"); ok {
		t.Fatal("invalid port accepted")
	}
}
