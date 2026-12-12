package httpapi

import (
	"testing"
	"time"
)

func TestLocalHistoryWindowQueryRequiresExplicitCanonicalBounds(t *testing.T) {
	ctx := HistoryConfig{DefaultPageSize: 20, MaxPageSize: 32}
	const example = "2026-12-12T03:04:05.123456789Z"
	if _, err := parseHistoryQuery("from="+example, ctx); err != ErrInvalidRequest {
		t.Fatal("standard history accidentally accepted local time filtering")
	}
	ctx.LocalTimeWindow = true
	q, err := parseHistoryQuery("from="+example+"&through=2026-12-13T00:00:00Z&pageSize=1", ctx)
	if err != nil || q.PageSize != 1 || q.From.Format(time.RFC3339Nano) != example || q.Through.Format(time.RFC3339Nano) != "2026-12-13T00:00:00Z" {
		t.Fatal("canonical filter not forwarded", err)
	}
	for _, raw := range []string{
		"from=", "from", "through=", "from=" + example + "&from=" + example,
		"from=2026-12-12T03:04:05%2B00:00", "from=2026-12-12T3:04:05Z",
		"from=2026-12-12T03:04:05.10Z", "from=2026-12-12T03:04:05.1234567891Z",
		"from=2026-12-12T03:04:05,1Z", "from=2026-02-29T03:04:05Z",
		"from=0001-01-01T00:00:00Z", "from=0000-01-01T00:00:01Z",
		"from=2026-12-12T03:04:60Z", "through=2026-12-12t03:04:05z",
	} {
		if _, err := parseHistoryQuery(raw, ctx); err != ErrInvalidRequest {
			t.Fatalf("noncanonical local window accepted: %s", raw)
		}
	}
	q, err = parseHistoryQuery("", ctx)
	if err != nil || q.PageSize != 20 || !q.From.IsZero() || !q.Through.IsZero() || q.PageToken != "" {
		t.Fatal("omitted query changed defaults")
	}
}
