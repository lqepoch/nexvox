// Package observability records process-local signals with fixed series and no private labels.
// Package observability 记录进程内运行信号，时间序列固定，不使用私有信息作为标签。
package observability

import (
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ContentType is the media type for the supported Prometheus text format.
// ContentType 是所支持的 Prometheus 文本格式的媒体类型。
const ContentType = "text/plain; version=0.0.4; charset=utf-8"

// Event is one of the fixed counters. Its zero value is not a sample.
// Event 表示一个固定计数项，零值不表示采样事件。
type Event uint8

const (
	// ConnectionOpened counts successful realtime connections.
	// ConnectionOpened 计数成功建立的实时连接。
	ConnectionOpened Event = iota + 1
	// ConnectionClosed counts closed realtime connections.
	// ConnectionClosed 计数关闭的实时连接。
	ConnectionClosed
	// RecoveryHit counts successful buffered recoveries.
	// RecoveryHit 计数成功完成的缓冲消息恢复。
	RecoveryHit
	// RecoveryMiss counts recoveries needing an application resync.
	// RecoveryMiss 计数需要应用层重新同步的恢复尝试。
	RecoveryMiss
	// RealtimeBackpressure counts rejection due to realtime queue pressure.
	// RealtimeBackpressure 计数因实时队列压力而被拒绝的操作。
	RealtimeBackpressure
	// AdmissionAllowed counts requests admitted by the applicable checks.
	// AdmissionAllowed 计数通过适用校验的请求。
	AdmissionAllowed
	// AdmissionMissingCredential counts requests without a required credential.
	// AdmissionMissingCredential 计数缺少必要凭据的请求。
	AdmissionMissingCredential
	// AdmissionDenied counts requests refused by authentication or policy.
	// AdmissionDenied 计数被身份验证或策略拒绝的请求。
	AdmissionDenied
	// AdmissionUnavailable counts attempts whose required authority was unavailable.
	// AdmissionUnavailable 计数无法查询必要权威状态的请求。
	AdmissionUnavailable
	// AdmissionLimited counts requests refused by the applicable budget.
	// AdmissionLimited 计数因额度限制被拒绝的请求。
	AdmissionLimited
	// MessageAccepted counts witnessed acceptance.
	// MessageAccepted 计数已证实的消息接收。
	MessageAccepted
	// MessagePersisted counts witnessed durable commits.
	// MessagePersisted 计数已证实的持久化提交。
	MessagePersisted
	// MessagePublished counts witnessed broker publication.
	// MessagePublished 计数已证实的消息代理发布。
	MessagePublished
	// MessageDelivered counts witnessed application delivery receipts.
	// MessageDelivered 计数已证实的应用层送达回执。
	MessageDelivered
	// MessageRead counts witnessed explicit read receipts.
	// MessageRead 计数已证实的明确已读回执。
	MessageRead
	eventEnd
)

const latencyBucketCount = 7

var latencyBounds = [latencyBucketCount]time.Duration{
	time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond,
	25 * time.Millisecond, 100 * time.Millisecond, 500 * time.Millisecond, time.Second,
}

type latency struct {
	buckets [latencyBucketCount]uint64
	count   uint64
	seconds float64
}

// Snapshot is an immutable copy for one collection instant.
// Snapshot 是某一采集时刻的不可变副本。
type Snapshot struct {
	counts  [eventEnd]uint64
	latency latency
}

// Recorder is safe for concurrent use. Its zero value is ready to record; do not copy after use.
// Recorder 可并发使用。零值可以直接记录，开始使用后不得复制。
type Recorder struct {
	mu sync.Mutex
	s  Snapshot
}

// Record increments one witnessed event without inferring any others.
// Record 只增加一个已证实的事件计数，不推定其他事件。
func (r *Recorder) Record(event Event) bool {
	if !valid(event) {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.s.counts[event] < math.MaxUint64 {
		r.s.counts[event]++
	}
	return true
}

// ObserveAcceptanceLatency records an elapsed measurement without changing acceptance counts.
// ObserveAcceptanceLatency 记录一次耗时测量，不改变消息接收计数。
func (r *Recorder) ObserveAcceptanceLatency(elapsed time.Duration) bool {
	if elapsed < 0 {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.s.latency.count == math.MaxUint64 {
		return true
	}
	r.s.latency.count++
	r.s.latency.seconds += elapsed.Seconds()
	for i, bound := range latencyBounds {
		if elapsed <= bound {
			r.s.latency.buckets[i]++
		}
	}
	return true
}

// Snapshot returns a coherent copy without retaining the recorder lock during export.
// Snapshot 返回一致性副本，并且在导出期间不持有记录器锁。
func (r *Recorder) Snapshot() Snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.s
}

// Count returns the sampled value and whether the event is defined.
// Count 返回采样数值以及该事件是否已定义。
func (s Snapshot) Count(event Event) (uint64, bool) {
	if !valid(event) {
		return 0, false
	}
	return s.counts[event], true
}

func valid(event Event) bool { return event > 0 && event < eventEnd }

// WritePrometheus writes Prometheus text 0.0.4 with stable, zero-initialized series.
// WritePrometheus 输出 Prometheus 文本 0.0.4，时间序列稳定并以零初始化。
func (s Snapshot) WritePrometheus(w io.Writer) error {
	var b strings.Builder
	writeCounters(&b, "nexvox_realtime_events_total", "Witnessed realtime events.", "event", s.counts[ConnectionOpened:AdmissionAllowed],
		[]string{"connection_opened", "connection_closed", "recovery_hit", "recovery_miss", "backpressure"})
	writeCounters(&b, "nexvox_admission_requests_total", "Admission decisions by outcome.", "outcome", s.counts[AdmissionAllowed:MessageAccepted],
		[]string{"allowed", "missing_credential", "denied", "unavailable", "limited"})
	writeCounters(&b, "nexvox_message_milestones_total", "Independently witnessed message milestones.", "milestone", s.counts[MessageAccepted:eventEnd],
		[]string{"accepted", "persisted", "published", "delivered", "read"})
	const name = "nexvox_message_acceptance_duration_seconds"
	fmt.Fprintf(&b, "# HELP %s Measured message acceptance latency in seconds.\n# TYPE %s histogram\n", name, name)
	for i, bound := range latencyBounds {
		fmt.Fprintf(&b, "%s_bucket{le=%q} %d\n", name, strconv.FormatFloat(bound.Seconds(), 'f', -1, 64), s.latency.buckets[i])
	}
	fmt.Fprintf(&b, "%s_bucket{le=\"+Inf\"} %d\n%s_sum %g\n%s_count %d\n", name, s.latency.count, name, s.latency.seconds, name, s.latency.count)
	n, err := io.WriteString(w, b.String())
	if err == nil && n != b.Len() {
		return io.ErrShortWrite
	}
	return err
}

func writeCounters(b *strings.Builder, name, help, label string, counts []uint64, values []string) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s counter\n", name, help, name)
	for i, value := range values {
		fmt.Fprintf(b, "%s{%s=%q} %d\n", name, label, value, counts[i])
	}
}
