package logging

// Module identifies a broad, fixed subsystem and never a resource or user.
// Module 标识固定的子系统类别，不标识资源或用户。
type Module uint8

// Modules are fixed code-owned labels; adding an emitter requires explicit wiring.
// 模块是代码管理的固定标签；添加事件发出者需要显式接入。
const (
	Platform Module = iota + 1
	Identity
	Session
	API
	Channel
	Realtime
	Message
	Moderation
	Storage
	Broker
	Operations
)

func (m Module) label() string {
	switch m {
	case Platform:
		return "platform"
	case Identity:
		return "identity"
	case Session:
		return "session"
	case API:
		return "api"
	case Channel:
		return "channel"
	case Realtime:
		return "realtime"
	case Message:
		return "message"
	case Moderation:
		return "moderation"
	case Storage:
		return "storage"
	case Broker:
		return "broker"
	case Operations:
		return "operations"
	default:
		return ""
	}
}

// Code names a registered event whose minimum verbosity is set in code.
// Code 标识已注册事件，其最低详细级别由代码设置。
type Code uint8

// Code describes diagnostic events, not audit actions or public error codes.
// Code 描述诊断事件，不是审计动作或公开错误码。
const (
	ModuleStarted Code = iota + 1
	ModuleStopped
	DependencyUnavailable
	RequestRejected
	WorkCompleted
	RetryScheduled
	StateTransition
	PolicyEvaluated
	StepObserved
	DispatchRetryDispositionRecorded
	DispatchClaimObserved
)

func (c Code) descriptor() (string, Level, string) {
	switch c {
	case ModuleStarted:
		return "module_started", Low, "info"
	case ModuleStopped:
		return "module_stopped", Low, "info"
	case DependencyUnavailable:
		return "dependency_unavailable", Low, "error"
	case RequestRejected:
		return "request_rejected", Medium, "warning"
	case WorkCompleted:
		return "work_completed", Medium, "info"
	case RetryScheduled:
		return "retry_scheduled", High, "info"
	case StateTransition:
		return "state_transition", High, "info"
	case PolicyEvaluated:
		return "policy_evaluated", High, "debug"
	case StepObserved:
		return "step_observed", Full, "debug"
	case DispatchRetryDispositionRecorded:
		return "dispatch_retry_disposition_recorded", High, "info"
	case DispatchClaimObserved:
		return "dispatch_claim_observed", Full, "debug"
	default:
		return "", 0, ""
	}
}

// Reason is an optional bounded classification, never an error or free text.
// Reason 是可选有界分类，不能包含原始错误或自由文本。
type Reason uint8

// Reasons convey coarse diagnostics without revealing resource identity.
// 原因仅表示粗粒度诊断，不暴露资源身份。
const (
	NoReason Reason = iota
	InvalidInput
	NotAllowed
	BudgetExceeded
	DependencyFailed
	Canceled
	Conflict
)

func (r Reason) label() (string, bool) {
	switch r {
	case NoReason:
		return "", true
	case InvalidInput:
		return "invalid_input", true
	case NotAllowed:
		return "not_allowed", true
	case BudgetExceeded:
		return "budget_exceeded", true
	case DependencyFailed:
		return "dependency_failed", true
	case Canceled:
		return "canceled", true
	case Conflict:
		return "conflict", true
	default:
		return "", false
	}
}

// Event contains only reviewed finite labels, with no arbitrary data fields.
// Event 只包含经审查的有限标签，不支持任意数据字段。
type Event struct {
	Module Module
	Code   Code
	Reason Reason
}
