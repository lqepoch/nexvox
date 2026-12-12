//go:build linux

package main

import (
	"reflect"
	"testing"
)

func TestCgroupDiagnosticsKeepRootAndAncestorAbsencesSeparate(t *testing.T) {
	for _, sessionPath := range []string{cgroupMount + "/job", cgroupMount + "/job/leaf"} {
		var d cgroupV2Diagnostics
		d.noteAbsent(cgroupMount, "cpu.max")
		d.noteAbsent(cgroupMount, "pids.current")
		d.noteAbsent(sessionPath, "cpu.max")
		d.noteAbsent(sessionPath, "cpu.max")
		d.noteAbsent(sessionPath, "not-a-controller")
		if !reflect.DeepEqual(d.MissingAtVisibleRoot, []string{"cpu.max", "pids.current"}) ||
			!reflect.DeepEqual(d.MissingBelowVisibleRoot, []string{"cpu.max"}) {
			t.Fatalf("ambiguous controller diagnostics: %+v", d)
		}
		p := plan{Peers: 24, Workers: 2, PerPeerKiB: 256, PerWorkerMiB: 32, CoordinatorMiB: 128, PortsReserved: 4096, RequiredCPUMilli: 1000}
		b := budget{CgroupV2: d, FDSoft: 1024, FDSoftKnown: true, CPUQuotaKnown: false}
		if r := calculate(p, b); r.Status != "blocked" || r.Resources.CPUQuotaKnown {
			t.Fatalf("diagnostics must not grant CPU readiness: %+v", r)
		}
	}
}

func TestControllerFieldsNeverParsesFailedRead(t *testing.T) {
	const plausible = "max 100000\n"
	if fields := controllerFields(plausible, false); fields != nil {
		t.Fatalf("failed read supplied CPU quota fields: %q", fields)
	}
	if fields := controllerFields(plausible, true); !reflect.DeepEqual(fields, []string{"max", "100000"}) {
		t.Fatalf("successful read lost CPU quota fields: %q", fields)
	}
}
