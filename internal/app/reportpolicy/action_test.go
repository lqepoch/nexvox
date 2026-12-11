package reportpolicy

import (
	"testing"

	"github.com/lqepoch/nexvox/internal/service/authorization"
	"github.com/lqepoch/nexvox/internal/service/report"
)

func TestOnlyExplicitReportSubmitMapsToReport(t *testing.T) {
	for _, action := range []report.Action{0, report.Submit, report.Submit + 1, 255} {
		want := action == report.Submit
		got, ok := ChannelAction(action)
		if ok != want || (want && got != authorization.Report) || (!want && got != 0) {
			t.Fatalf("unexpected action binding for %d: %d %t", action, got, ok)
		}
	}
}
