// Command realtime-report verifies the internal consistency of a local L1 runner report offline.
// realtime-report 命令离线核验本地 L1 测试报告内的数据一致性。
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"regexp"
	"time"
)

const maxReportBytes = 16 * 1024
const expectedScope = "ephemeral IPv4 localhost, same process, JSON WS, in-memory broker, no TLS"

type report struct {
	Warmup struct {
		Witnessed    int     `json:"witnessed_peers"`
		Publications int     `json:"successful_publications"`
		Elapsed      float64 `json:"elapsed_ms"`
	} `json:"warmup"`
	Status      string  `json:"status"`
	Scope       string  `json:"scope"`
	Platform    string  `json:"platform"`
	CPUs        int     `json:"logical_cpus"`
	Go          string  `json:"go"`
	Server      string  `json:"centrifuge_server"`
	SDK         string  `json:"centrifuge_go_sdk"`
	FDLimit     uint64  `json:"open_file_soft_limit"`
	Connections int     `json:"requested_connections"`
	Established int     `json:"established_subscriptions"`
	Workers     int     `json:"setup_workers"`
	Rooms       int     `json:"rooms"`
	Rate        int     `json:"offered_publications_per_second"`
	Seconds     float64 `json:"offered_duration_seconds"`
	Published   int     `json:"successful_publications"`
	PublishCall struct {
		Samples int `json:"samples"`
		latency
	} `json:"publish_call_ms"`
	Expected     int     `json:"expected_deliveries"`
	Observed     int     `json:"observed_unique_deliveries"`
	Reconciled   int     `json:"peers_reconciled"`
	Missing      int     `json:"missing_deliveries"`
	Duplicates   int     `json:"duplicates"`
	Unexpected   int     `json:"unexpected_deliveries"`
	SDKErrors    int     `json:"sdk_errors"`
	Setup        float64 `json:"setup_ms"`
	Window       float64 `json:"delivery_window_ms"`
	DeliveryRate float64 `json:"observed_deliveries_per_second"`
	Scheduled    latency `json:"scheduled_to_callback_ms"`
	Callback     latency `json:"publish_start_to_callback_ms"`
	MaxLag       float64 `json:"max_scheduling_lag_ms"`
}

type latency struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
}

var goVersion = regexp.MustCompile(`^go1\.[0-9]+\.[0-9]+$`)

// verify accepts the known witnessed local Linux profile schema only. It
// verifies arithmetic and scope, not that an input report is authentic.
// verify 仅接收已知的 Linux 本地预热报告格式；校验计算和范围，不证明报告来源真实。
func verify(input io.Reader) error {
	raw, err := io.ReadAll(io.LimitReader(input, maxReportBytes+1))
	if err != nil {
		return err
	}
	if len(raw) > maxReportBytes {
		return errors.New("report exceeds input size bound")
	}
	if err = checkShape(raw); err != nil {
		return err
	}
	var r report
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&r); err != nil {
		return errors.New("malformed report fields")
	}
	return verifyReport(r)
}

func verifyReport(r report) error {
	if r.Status != "passed" || r.Scope != expectedScope || r.Platform != "linux/amd64" ||
		r.CPUs < 1 || r.CPUs > 1024 || !goVersion.MatchString(r.Go) || r.Server != "v0.40.1" || r.SDK != "v0.13.0" {
		return errors.New("unsupported execution scope, status, or toolchain")
	}
	if r.Connections < 1 || r.Connections > 1000 || r.Workers < 1 || r.Workers > 64 || r.Rooms < 1 || r.Rooms > min(64, r.Connections) ||
		r.Rate < 1 || r.Rate > 100 || r.Seconds < 1 || r.Seconds > 10 || r.FDLimit < uint64(2*r.Connections+256) {
		return errors.New("profile outside guarded L1 bounds")
	}
	duration := time.Duration(math.Round(r.Seconds * float64(time.Second)))
	if duration.Seconds() != r.Seconds {
		return errors.New("offered duration does not represent integer nanoseconds")
	}
	publishes := int(int64(duration) * int64(r.Rate) / int64(time.Second))
	if publishes < r.Rooms || r.Published != publishes || r.PublishCall.Samples != publishes {
		return errors.New("timed publish count does not match offered profile")
	}
	if r.Established != r.Connections || r.Warmup.Witnessed != r.Connections || r.Reconciled != r.Connections ||
		r.Warmup.Publications < r.Rooms || r.Warmup.Publications > 5*r.Rooms {
		return errors.New("peer or warmup reconciliation mismatch")
	}
	// Room sizes and offered events each round-robin from room zero. Multiplying
	// averages would over-/under-count uneven rooms.
	// 客户端和事件各自从零号房间轮转；不能用平均数推算不均匀房间的投递数。
	expected := 0
	for i := range r.Rooms {
		peers := (r.Connections + r.Rooms - 1 - i) / r.Rooms
		events := (publishes + r.Rooms - 1 - i) / r.Rooms
		expected += peers * events
	}
	if expected > 250000 || r.Expected != expected || r.Observed != expected ||
		r.Missing != 0 || r.Duplicates != 0 || r.Unexpected != 0 || r.SDKErrors != 0 {
		return errors.New("timed deliveries or anomaly counters do not match exact room accounting")
	}
	window, ok := measuredWindow(r.Window)
	minimumWindow := time.Duration(publishes-1) * time.Second / time.Duration(r.Rate)
	if !ok || window < minimumWindow {
		return errors.New("invalid or impossible measured delivery window")
	}
	expectedRate := float64(expected) / window.Seconds()
	if !positiveFinite(expectedRate) || !positiveFinite(r.DeliveryRate) ||
		!positiveFinite(r.Setup) || !positiveFinite(r.Warmup.Elapsed) ||
		r.PublishCall.Max > r.Window || r.Scheduled.Max > r.Window || r.Callback.Max > r.Window ||
		math.Abs(r.DeliveryRate-expectedRate) > expectedRate*1e-9 ||
		r.MaxLag < 0 || r.MaxLag-r.Scheduled.Max > float64(time.Nanosecond)/float64(time.Millisecond) ||
		!monotonic(r.PublishCall.latency) || !monotonic(r.Scheduled) || !monotonic(r.Callback) ||
		r.Scheduled.P50 < r.Callback.P50 || r.Scheduled.P95 < r.Callback.P95 ||
		r.Scheduled.P99 < r.Callback.P99 || r.Scheduled.Max < r.Callback.Max {
		return errors.New("inconsistent timing or rate summaries")
	}
	return nil
}

func positiveFinite(value float64) bool {
	return value > 0 && !math.IsInf(value, 0) && !math.IsNaN(value)
}

func measuredWindow(milliseconds float64) (time.Duration, bool) {
	if !positiveFinite(milliseconds) {
		return 0, false
	}
	// Restrict conversion to the exact integer range of float64 nanoseconds and
	// accept only values that round-trip through the producer's unit conversion.
	// 仅转换 float64 可精确表示的整数纳秒，并要求与生成端单位转换精确往返。
	nanoseconds := math.Round(milliseconds * float64(time.Millisecond))
	if nanoseconds < 1 || nanoseconds > 1<<53 {
		return 0, false
	}
	duration := time.Duration(nanoseconds)
	return duration, float64(duration)/float64(time.Millisecond) == milliseconds
}

func monotonic(d latency) bool {
	return d.P50 >= 0 && d.P95 >= d.P50 && d.P99 >= d.P95 && d.Max >= d.P99
}

func main() {
	if len(os.Args) != 1 {
		fmt.Fprintln(os.Stderr, "usage: realtime-report < local-runner-report.json")
		os.Exit(2)
	}
	if err := verify(os.Stdin); err != nil {
		fmt.Fprintln(os.Stderr, "local L1 report rejected:", err)
		os.Exit(2)
	}
	fmt.Println("Local L1 report is internally consistent; provenance and production acceptance are not verified.")
}
