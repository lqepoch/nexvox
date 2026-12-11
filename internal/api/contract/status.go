// Package contract declares public API outcomes without starting or importing a transport server.
// Package contract 定义公开 API 结果，不启动或引入传输服务。
package contract

// Reason is a stable public error category, never a backend error string.
// Reason 是稳定的公开错误类别，不使用后端错误原文。
type Reason string

const (
	// Invalid is a malformed or invalid request.
	// Invalid 表示请求格式错误或内容无效。
	Invalid Reason = "invalid_request"
	// Unauthenticated means valid credentials were not established.
	// Unauthenticated 表示未建立有效的身份凭据。
	Unauthenticated Reason = "unauthenticated"
	// NotFound is returned for both an absent and a deliberately concealed resource.
	// NotFound 同时用于资源不存在和故意隐藏的情况。
	NotFound Reason = "not_found"
	// Denied is used only when exposing the permission refusal is allowed.
	// Denied 仅在允许公开权限拒绝时使用。
	Denied Reason = "permission_denied"
	// Unavailable is a transient inability to establish authoritative state or serve a request.
	// Unavailable 表示暂时无法核实权威状态或处理请求。
	Unavailable Reason = "unavailable"
	// ResourceExhausted means a quota, rate, or capacity limit refused the request.
	// ResourceExhausted 表示配额、速率或容量限制拒绝了请求。
	ResourceExhausted Reason = "resource_exhausted"
	// Conflict means replaying the same request would not resolve a state or idempotency conflict.
	// Conflict 表示原样重试无法消除状态或幂等冲突。
	Conflict Reason = "conflict"
	// Internal is the safe fallback for unclassified failures.
	// Internal 是未分类故障的安全回退类别。
	Internal Reason = "internal"
)

// RetryAdvice states when retry is appropriate for replay-safe operations only.
// RetryAdvice 仅指示可安全重放操作适宜重试的条件。
type RetryAdvice uint8

const (
	// NoRetry means do not automatically retry the unchanged request.
	// NoRetry 表示不要自动重试未修改的请求。
	NoRetry RetryAdvice = iota
	// RetryWithBackoff means consider retry with bounded backoff and jitter.
	// RetryWithBackoff 表示可考虑使用有界退避和随机抖动重试。
	RetryWithBackoff
	// RetryWithHint means retry only when an authoritative reset or retry hint exists.
	// RetryWithHint 表示有权威重置时间或重试提示时才可重试。
	RetryWithHint
)

// Status describes a canonical public error and its REST and gRPC equivalents.
// Status 描述规范的公开错误及其对应的 REST 和 gRPC 状态。
type Status struct {
	Reason Reason
	HTTP   int
	GRPC   string
	Retry  RetryAdvice
}

// ForReason maps only public categories; an unknown value cannot escape as response data.
// ForReason 只映射公开类别；未知值不会被原样带入响应。
func ForReason(reason Reason) Status {
	switch reason {
	case Invalid:
		return Status{Invalid, 400, "INVALID_ARGUMENT", NoRetry}
	case Unauthenticated:
		return Status{Unauthenticated, 401, "UNAUTHENTICATED", NoRetry}
	case NotFound:
		return Status{NotFound, 404, "NOT_FOUND", NoRetry}
	case Denied:
		return Status{Denied, 403, "PERMISSION_DENIED", NoRetry}
	case Unavailable:
		return Status{Unavailable, 503, "UNAVAILABLE", RetryWithBackoff}
	case ResourceExhausted:
		return Status{ResourceExhausted, 429, "RESOURCE_EXHAUSTED", RetryWithHint}
	case Conflict:
		return Status{Conflict, 409, "FAILED_PRECONDITION", NoRetry}
	default:
		return Status{Internal, 500, "INTERNAL", NoRetry}
	}
}
