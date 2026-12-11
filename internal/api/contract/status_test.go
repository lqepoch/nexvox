package contract

import "testing"

func TestPublicStatus(t *testing.T) {
	// Stable reason strings are part of the public response contract.
	// 稳定的错误类别字符串是公开响应契约的一部分。
	for _, tc := range []struct {
		name  string
		input Reason
		want  Status
	}{
		{"invalid", Invalid, Status{"invalid_request", 400, "INVALID_ARGUMENT", NoRetry}},
		{"unauthenticated", Unauthenticated, Status{"unauthenticated", 401, "UNAUTHENTICATED", NoRetry}},
		{"absent", NotFound, Status{"not_found", 404, "NOT_FOUND", NoRetry}},
		{"concealed", NotFound, Status{"not_found", 404, "NOT_FOUND", NoRetry}},
		{"explicitly disclosable denial", Denied, Status{"permission_denied", 403, "PERMISSION_DENIED", NoRetry}},
		{"authority outage", Unavailable, Status{"unavailable", 503, "UNAVAILABLE", RetryWithBackoff}},
		{"budget exceeded", ResourceExhausted, Status{"resource_exhausted", 429, "RESOURCE_EXHAUSTED", RetryWithHint}},
		{"conflict", Conflict, Status{"conflict", 409, "FAILED_PRECONDITION", NoRetry}},
		{"internal", Internal, Status{"internal", 500, "INTERNAL", NoRetry}},
		{"unset", "", Status{"internal", 500, "INTERNAL", NoRetry}},
		{"unknown or private input", "private diagnostic", Status{"internal", 500, "INTERNAL", NoRetry}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := ForReason(tc.input); got != tc.want {
				t.Fatalf("ForReason(%q) = %+v; want %+v", tc.input, got, tc.want)
			}
		})
	}
}
