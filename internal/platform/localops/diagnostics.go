package localops

import (
	"fmt"
	"io"

	"github.com/lqepoch/nexvox/internal/observability/logging"
)

// writeDiagnostics exposes a bounded set of process-local counters, not sink data.
// writeDiagnostics 仅公开固定的进程内计数器，不公开输出内容。
func writeDiagnostics(w io.Writer, s logging.PumpStats) error {
	const format = "# HELP nexvox_diagnostic_filtered_total Diagnostic events intentionally filtered by verbosity.\n" +
		"# TYPE nexvox_diagnostic_filtered_total counter\n" +
		"nexvox_diagnostic_filtered_total %d\n" +
		"# HELP nexvox_diagnostic_discards_total Diagnostic events discarded without a sink write attempt.\n" +
		"# TYPE nexvox_diagnostic_discards_total counter\n" +
		"nexvox_diagnostic_discards_total{reason=\"overflow\"} %d\n" +
		"nexvox_diagnostic_discards_total{reason=\"closed\"} %d\n" +
		"nexvox_diagnostic_discards_total{reason=\"invalid\"} %d\n" +
		"nexvox_diagnostic_discards_total{reason=\"shutdown\"} %d\n" +
		"# HELP nexvox_diagnostic_sink_failures_total Unsuccessful diagnostic write attempts; partial output is possible.\n" +
		"# TYPE nexvox_diagnostic_sink_failures_total counter\n" +
		"nexvox_diagnostic_sink_failures_total %d\n"
	_, err := fmt.Fprintf(w, format, s.Filtered, s.Overflow, s.Closed, s.Invalid, s.ShutdownDrops, s.SinkFailures)
	return err
}
