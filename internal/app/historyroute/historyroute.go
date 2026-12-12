// Package historyroute composes volatile, explicitly shared history for both v1 transports.
// Package historyroute 为两种 v1 传输协议组装易失且明确共享的历史记录。
package historyroute

import (
	"context"
	"errors"

	"github.com/lqepoch/nexvox/internal/api/contract"
	grpcapi "github.com/lqepoch/nexvox/internal/api/grpc"
	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/observability/logging"
	"github.com/lqepoch/nexvox/internal/service/history"
)

// ErrConfig means that the shared allowlist, policy, repository, or bounded history configuration is invalid.
// ErrConfig 表示共享允许列表、策略、存储或历史服务边界配置无效。
var ErrConfig = errors.New("invalid local history composition")

// Config names shared routes and the service's explicit clock, key, and request limits.
// Config 指定共享路由及服务的明确时钟、密钥和请求限制。
type Config struct {
	SharedRoutes []channel.WorldChannelKey
	History      history.Config
	Diagnostics  DiagnosticRecorder
}

// Adapters provides one history use case and cursor format to the two transports.
// Adapters 为两种传输协议提供同一历史用例及游标格式。
type Adapters struct {
	service     *history.Service
	diagnostics DiagnosticRecorder
}

// DiagnosticRecorder is the shared process pump's best-effort nonblocking boundary.
// DiagnosticRecorder 是进程共享日志泵的非阻塞、尽力记录边界。
type DiagnosticRecorder interface {
	TryLog(logging.Event)
}

// New binds actual accepted memory records to an explicit policy for whole-route visibility.
// New 将真实内存接收记录绑定到明确的整条路由可见性策略。
// It never selects private-record or durable history implicitly.
// 不会隐式选择私有逐记录历史或持久化历史。
func New(repo *memory.Repository, authority history.Authorizer, cfg Config) (*Adapters, error) {
	if authority == nil {
		return nil, ErrConfig
	}
	reader, err := memory.NewHistoryReader(repo, cfg.SharedRoutes)
	if err != nil {
		return nil, ErrConfig
	}
	known := make(map[channel.WorldChannelKey]struct{}, len(cfg.SharedRoutes))
	for _, route := range cfg.SharedRoutes {
		known[route] = struct{}{}
	}
	core, err := history.New(visibleRoute{authority: authority, allowed: known}, reader, cfg.History)
	if err != nil {
		return nil, ErrConfig
	}
	return &Adapters{service: core, diagnostics: cfg.Diagnostics}, nil
}

// REST returns the actual history port for the REST v1 handler.
// REST 返回 REST v1 处理器使用的真实历史端口。
func (a *Adapters) REST() httpapi.Historian {
	if a == nil {
		return restPort{}
	}
	return restPort{a}
}

// GRPC returns the actual history port for the gRPC v1 server.
// GRPC 返回 gRPC v1 服务端使用的真实历史端口。
func (a *Adapters) GRPC() grpcapi.Historian {
	if a == nil {
		return grpcPort{}
	}
	return grpcPort{a}
}

type visibleRoute struct {
	authority history.Authorizer
	allowed   map[channel.WorldChannelKey]struct{}
}

func (v visibleRoute) AuthorizeHistory(ctx context.Context, actor history.Actor, route channel.WorldChannelKey) error {
	// An unknown or deliberately unexposed route must not reach the underlying policy or reader.
	// 未知或刻意不开放的路由不得到达底层策略或读取端口。
	if _, ok := v.allowed[route]; !ok {
		return history.ErrNotFound
	}
	return v.authority.AuthorizeHistory(ctx, actor, route)
}

type restPort struct{ app *Adapters }
type grpcPort struct{ app *Adapters }

var _ httpapi.Historian = restPort{}
var _ grpcapi.Historian = grpcPort{}

func (p restPort) ListMessages(ctx context.Context, query httpapi.HistoryQuery) (httpapi.HistoryPage, error) {
	page, reason := p.app.list(ctx, query.Actor.Tenant, query.Actor.Subject, query.Channel, query.PageSize, query.PageToken, history.Filter{From: query.From, Through: query.Through})
	switch reason {
	case "":
		return httpapi.HistoryPage{Messages: page.Messages, NextPageToken: page.NextCursor}, nil
	case contract.Invalid:
		return httpapi.HistoryPage{}, httpapi.ErrInvalidRequest
	case contract.NotFound:
		return httpapi.HistoryPage{}, httpapi.ErrNotFound
	case contract.Denied:
		return httpapi.HistoryPage{}, httpapi.ErrDenied
	default:
		return httpapi.HistoryPage{}, httpapi.ErrUnavailable
	}
}

func (p grpcPort) ListMessages(ctx context.Context, query grpcapi.HistoryQuery) (grpcapi.HistoryPage, error) {
	page, reason := p.app.list(ctx, query.Actor.Tenant, query.Actor.Subject, query.Channel, query.PageSize, query.PageToken, history.Filter{})
	if reason != "" {
		return grpcapi.HistoryPage{}, grpcapi.Failure(reason)
	}
	return grpcapi.HistoryPage{Messages: page.Messages, NextPageToken: page.NextCursor}, nil
}

// list owns one application outcome after transport admission, not a wire-delivery result.
// list 只记录协议准入后的一个应用结果，不表示协议层已送达。
func (a *Adapters) list(ctx context.Context, tenant channel.TenantID, subject string,
	route channel.WorldChannelKey, size uint32, cursor string, filter history.Filter) (history.Page, contract.Reason) {
	page, reason := a.listResult(ctx, tenant, subject, route, size, cursor, filter)
	if a != nil && a.diagnostics != nil {
		a.diagnostics.TryLog(historyDiagnostic(reason))
	}
	return page, reason
}

func (a *Adapters) listResult(ctx context.Context, tenant channel.TenantID, subject string,
	route channel.WorldChannelKey, size uint32, cursor string, filter history.Filter) (history.Page, contract.Reason) {
	if a == nil || a.service == nil {
		return history.Page{}, contract.Unavailable
	}
	page, err := a.service.List(ctx, history.Actor{Tenant: tenant, Subject: subject},
		history.Query{Route: route, PageSize: size, Cursor: cursor, Filter: filter})
	switch {
	case err == nil:
		return page, ""
	case errors.Is(err, history.ErrInvalid):
		return history.Page{}, contract.Invalid
	case errors.Is(err, history.ErrNotFound):
		return history.Page{}, contract.NotFound
	case errors.Is(err, history.ErrDenied):
		return history.Page{}, contract.Denied
	default:
		return history.Page{}, contract.Unavailable
	}
}

// historyDiagnostic collapses all concealed and denied reads, independent of stage or transport.
// historyDiagnostic 合并所有隐匿和被拒读取，不区分阶段或协议。
func historyDiagnostic(reason contract.Reason) logging.Event {
	switch reason {
	case "":
		return logging.Event{Module: logging.Message, Code: logging.WorkCompleted}
	case contract.Invalid:
		return logging.Event{Module: logging.Message, Code: logging.RequestRejected, Reason: logging.InvalidInput}
	case contract.NotFound, contract.Denied:
		return logging.Event{Module: logging.Message, Code: logging.RequestRejected, Reason: logging.NotAllowed}
	default:
		// Unavailable does not identify a provider: cancellation, timeouts and unknown failures share it.
		// 不可用不指向特定供应方：取消、超时和未知错误共用该结果。
		return logging.Event{Module: logging.Message, Code: logging.RequestRejected}
	}
}
