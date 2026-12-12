// Package membershipdelta composes membership application with optional diagnostics.
// membershipdelta 包将成员变更用例与可选诊断输出组装。
package membershipdelta

import (
	"context"
	"math"
	"time"

	"github.com/lqepoch/nexvox/internal/observability/logging"
	"github.com/lqepoch/nexvox/internal/service/membership"
)

// Application composes the real membership service and the shared diagnostics pump.
// Application 组装真实成员关系服务与共享诊断泵。
type Application struct {
	service *membership.Service
	pump    *logging.Pump
}

// New wraps an existing membership service; a nil pump disables diagnostic offers.
// New 封装现有成员关系服务；诊断泵为 nil 时不提交诊断事件。
func New(service *membership.Service, pump *logging.Pump) (*Application, error) {
	if service == nil {
		return nil, membership.ErrInvalid
	}
	return &Application{service: service, pump: pump}, nil
}

// Apply forwards one operation without retry or result changes. Diagnostics describe
// a confirmed service result, not persistence or the type of membership change.
// Apply 转发一次操作，不重试也不改变结果。诊断只描述已确认的服务结果，
// 不代表持久化，也不披露成员关系变更类型。
func (a *Application) Apply(ctx context.Context, actor membership.ServerBinding, delta membership.Delta) (uint64, error) {
	revision, err := a.service.Apply(ctx, actor, delta)
	if a.pump != nil && err == nil && delta.Expected != math.MaxUint64 &&
		revision == delta.Expected+1 && ctx != nil && ctx.Err() == nil {
		if deadline, ok := ctx.Deadline(); !ok || time.Now().Before(deadline) {
			a.pump.TryLog(logging.Event{Module: logging.Channel, Code: logging.WorkCompleted})
		}
	}
	return revision, err
}
