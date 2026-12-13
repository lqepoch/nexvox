// Package worldruntime assembles World ingress and dispatch without choosing providers.
// worldruntime 包组装世界频道入口和分发，不选择提供方。
package worldruntime

import (
	"context"
	"errors"
	"net/http"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/dispatch"
	"github.com/lqepoch/nexvox/internal/app/outbox"
	"github.com/lqepoch/nexvox/internal/app/send"
)

// NewIngress composes the shared World send service and its accepted-only REST handler.
// NewIngress 组装共享的世界频道发送服务及仅确认接收的 REST 处理器。
// A host owns admission, listener setup and the separately bounded HTTP budget.
// 宿主负责准入、监听及单独受限的 HTTP 预算。
func NewIngress(auth httpapi.Authenticator, authorize send.Authorizer, appendTo send.Appender, cfg send.Config, httpTimeout time.Duration, diagnostics httpapi.SendDiagnostics) (http.Handler, error) {
	sender, err := send.New(authorize, appendTo, cfg)
	if err != nil {
		return nil, err
	}
	return httpapi.NewSendHandlerWithDiagnostics(auth, restSender{service: sender}, httpTimeout, diagnostics)
}

// NewDispatch adds the explicit dispatch worker without starting a poller or listener.
// NewDispatch 加入显式分发工作器，不启动轮询器或监听端口。
// The host supplies an outbox from the same storage owner as its ingress appender.
// 宿主提供与入口写入器归同一存储所有者管理的发件箱。
func NewDispatch(store outbox.Store, publisher dispatch.Publisher, cfg dispatch.Config, diagnostics dispatch.DiagnosticRecorder) (*dispatch.Dispatcher, error) {
	cfg.Diagnostics = diagnostics
	return dispatch.New(store, publisher, cfg)
}

type restSender struct{ service *send.Service }

func (r restSender) SendMessage(ctx context.Context, request httpapi.SendCommand) (httpapi.SendReceipt, error) {
	result, err := r.service.Send(ctx, send.VerifiedActor{Tenant: request.Actor.Tenant, Subject: request.Actor.Subject},
		send.Command{Route: request.Channel, IdempotencyKey: request.IdempotencyKey, Body: request.Body})
	return sendRESTReceipt(result, err)
}

func sendRESTReceipt(result send.Result, err error) (httpapi.SendReceipt, error) {
	var limited send.RateLimited
	switch {
	case errors.As(err, &limited):
		return httpapi.SendReceipt{}, httpapi.SendRateLimited{RetryAfter: limited.RetryAfter}
	case err == nil:
		return httpapi.SendReceipt{ID: result.MessageID, Delivery: result.Delivery}, nil
	case errors.Is(err, send.ErrDenied):
		return httpapi.SendReceipt{}, httpapi.ErrDenied
	case errors.Is(err, send.ErrInvalid):
		return httpapi.SendReceipt{}, httpapi.ErrInvalidRequest
	case errors.Is(err, send.ErrConflict):
		return httpapi.SendReceipt{}, httpapi.ErrConflict
	default:
		return httpapi.SendReceipt{}, httpapi.ErrUnavailable
	}
}
