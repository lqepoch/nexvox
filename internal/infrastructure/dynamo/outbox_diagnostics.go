package dynamo

import (
	"errors"

	"github.com/lqepoch/nexvox/internal/observability/logging"
)

// NewRepositoryWithDiagnostics attaches the process-owned recorder to new writes.
// NewRepositoryWithDiagnostics 为新写入接入进程拥有的诊断记录器。
// A nil recorder leaves behavior unchanged; the caller still owns the SDK client.
// 记录器为 nil 时行为不变；调用方仍拥有 SDK 客户端。
func NewRepositoryWithDiagnostics(client Client, table string, layout OutboxLayout, recorder *logging.Pump) (*Repository, error) {
	repo, err := NewRepositoryWithLayout(client, table, layout)
	if err != nil {
		return nil, err
	}
	repo.diagnostics = recorder
	return repo, nil
}

func logAppendOutcome(recorder *logging.Pump, result error) {
	event := logging.Event{Module: logging.Storage}
	switch {
	case result == nil:
		// Includes a valid reconciled receipt, not proof of a new write.
		// 包含有效的对账回执，不证明进行了新的写入。
		event.Code = logging.WorkCompleted
	case errors.Is(result, ErrConflict):
		event.Code, event.Reason = logging.RequestRejected, logging.Conflict
	default:
		// Unknown, corrupt, and deferred results need explicit event definitions.
		// 未确认、损坏和延迟的结果需要单独定义诊断事件。
		return
	}
	recorder.TryLog(event)
}
