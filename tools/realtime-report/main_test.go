package main

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"testing"
)

func fixtureReport() report {
	r := report{
		Status: "passed", Scope: expectedScope, Platform: "linux/amd64", CPUs: 9, Go: "go1.27.5", Server: "v0.40.1", SDK: "v0.13.0",
		FDLimit: 16384, Connections: 11, Established: 11, Workers: 8, Rooms: 3, Rate: 10, Seconds: 1, Published: 10, Reconciled: 11,
		Expected: 37, Observed: 37, Setup: 50, Window: 925, DeliveryRate: 40, Callback: latency{1, 2, 3, 4}, Scheduled: latency{2, 3, 4, 5}, MaxLag: 1,
	}
	r.Warmup.Witnessed, r.Warmup.Publications, r.Warmup.Elapsed = 11, 3, 10
	r.PublishCall.Samples = 10
	r.PublishCall.latency = latency{.1, .2, .3, 1}
	return r
}

func TestVerifierRecomputesUnevenRoomsAndTimedSamples(t *testing.T) {
	good := fixtureReport()
	for name, mutate := range map[string]func(*report){
		"room averaging":             func(r *report) { r.Expected, r.Observed = 36, 36 },
		"warmup in publish stats":    func(r *report) { r.Published += 3; r.PublishCall.Samples += 3 },
		"partial readiness":          func(r *report) { r.Warmup.Witnessed-- },
		"unwitnessed recovery phase": func(r *report) { r.Warmup.Publications = 2 },
		"wrong scope":                func(r *report) { r.Scope = "deployed 10k" },
		"wrong runner version":       func(r *report) { r.SDK = "(devel)" },
		"oversized profile":          func(r *report) { r.Connections = 1001 },
		"impossible window":          func(r *report) { r.Window = 500; r.DeliveryRate = 74 },
		"untested rate":              func(r *report) { r.DeliveryRate++ },
		"percentile order":           func(r *report) { r.Callback.P99 = 0 },
		"dropped delivery":           func(r *report) { r.Observed--; r.Missing++ },
	} {
		t.Run(name, func(t *testing.T) {
			r := good
			mutate(&r)
			raw, err := json.Marshal(r)
			if err != nil {
				t.Fatal(err)
			}
			if verify(bytes.NewReader(raw)) == nil {
				t.Fatal("accepted inconsistent evidence")
			}
		})
	}
	raw, err := json.Marshal(good)
	if err != nil {
		t.Fatal(err)
	}
	if err = verify(bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
}

func TestVerifierRejectsIncompleteDuplicateAndOversizedInputs(t *testing.T) {
	raw, err := json.Marshal(fixtureReport())
	if err != nil {
		t.Fatal(err)
	}
	encoded := string(raw)
	for name, bad := range map[string]string{
		"missing zero counter":   strings.Replace(encoded, `,"missing_deliveries":0`, "", 1),
		"null zero counter":      strings.Replace(encoded, `"missing_deliveries":0`, `"missing_deliveries":null`, 1),
		"duplicate status":       strings.Replace(encoded, `"status":"passed"`, `"status":"failed","status":"passed"`, 1),
		"duplicate nested value": strings.Replace(encoded, `"p95":0.2`, `"p95":0.1,"p95":0.2`, 1),
		"wrong case":             strings.Replace(encoded, `"status"`, `"Status"`, 1),
		"second report":          encoded + encoded,
		"trailing bytes":         encoded + "junk",
		"oversized":              encoded + strings.Repeat(" ", maxReportBytes),
	} {
		t.Run(name, func(t *testing.T) {
			if verify(strings.NewReader(bad)) == nil {
				t.Fatal("accepted malformed evidence")
			}
		})
	}
}

func onePublishReport() report {
	r := fixtureReport()
	r.Connections, r.Established, r.Reconciled, r.Warmup.Witnessed = 1, 1, 1, 1
	r.Rooms, r.Rate, r.Published, r.PublishCall.Samples, r.Warmup.Publications = 1, 1, 1, 1, 1
	r.Expected, r.Observed, r.Window, r.DeliveryRate = 1, 1, 20, 50
	r.PublishCall.latency, r.Scheduled, r.Callback = latency{}, latency{}, latency{}
	r.MaxLag = 0
	return r
}

func TestSinglePublicationRejectsZeroAndUnrepresentableWindow(t *testing.T) {
	for name, window := range map[string]float64{
		"zero": 0, "positive subnanosecond": 1e-7, "positive underflow": 1e-300,
		"fractional nanosecond": 1.0000001, "excessive": 1e300,
	} {
		t.Run(name, func(t *testing.T) {
			r := onePublishReport()
			r.Window, r.DeliveryRate = window, 7
			raw, err := json.Marshal(r)
			if err != nil {
				t.Fatal(err)
			}
			if verify(bytes.NewReader(raw)) == nil {
				t.Fatal("accepted an arbitrary rate with an invalid window")
			}
		})
	}
	for _, value := range []float64{math.Inf(1), math.Inf(-1), math.NaN()} {
		r := onePublishReport()
		r.Window = value
		if verifyReport(r) == nil {
			t.Fatal("accepted nonfinite window")
		}
		r = onePublishReport()
		r.DeliveryRate = value
		if verifyReport(r) == nil {
			t.Fatal("accepted nonfinite rate")
		}
	}
}

func TestLinuxUnlimitedFDAndSchedulingLag(t *testing.T) {
	r := onePublishReport()
	r.FDLimit = math.MaxUint64
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := verify(bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
	r.MaxLag = 0.000001
	if err := verifyReport(r); err != nil {
		t.Fatalf("rejected one-nanosecond tolerance: %v", err)
	}
	r.MaxLag = 0.000002
	if verifyReport(r) == nil {
		t.Fatal("lag may not exceed the worst measured schedule-to-callback")
	}
}
