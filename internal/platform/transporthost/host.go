// Package transporthost owns an already prepared HTTP listener's serve and drain.
// transporthost 包拥有已准备 HTTP 监听器的服务和排空过程。
package transporthost

import (
	"context"
	"errors"
	"net"
	"net/http"
)

var (
	// ErrConfiguration rejects a missing server, listener, or upgraded-app closer.
	// ErrConfiguration 拒绝缺少服务器、监听器或升级应用关闭函数的配置。
	ErrConfiguration = errors.New("transport host requires a server, listener and application closer")

	// ErrShutdownContext rejects shutdown without a deadline.
	// ErrShutdownContext 拒绝没有截止时间的关闭。
	ErrShutdownContext = errors.New("transport host shutdown requires a deadline")
)

// Host owns exactly one Serve call and its immutable completion.
// Host 拥有恰好一次 Serve 调用及其不可变完成结果。
type Host struct {
	server   *http.Server
	closeApp func(context.Context) error
	done     chan struct{}
	serveErr error
}

// Start transfers the already-bound listener to HTTP Serve. The caller owns
// routing, readiness, and admission policy; closeApp must honor its context.
// Start 把已绑定监听器交给 HTTP Serve。调用方拥有路由、就绪及准入策略；
// closeApp 必须遵守上下文。
func Start(server *http.Server, listener net.Listener, closeApp func(context.Context) error) (*Host, error) {
	if server == nil || listener == nil || closeApp == nil {
		return nil, ErrConfiguration
	}
	h := &Host{server: server, closeApp: closeApp, done: make(chan struct{})}
	go func() {
		h.serveErr = server.Serve(listener)
		close(h.done)
	}()
	return h, nil
}

// Done closes after Serve has published its result. Observing it does not
// consume the result needed by shutdown.
// Done 在 Serve 发布结果后关闭；观察完成不会消耗关闭阶段所需结果。
func (h *Host) Done() <-chan struct{} { return h.done }

// Shutdown is called once by the host owner after closing admission. It
// overlaps HTTP and application closure under the caller's one fresh deadline.
// HTTP shutdown does not close upgraded connections; closeApp owns them.
// Shutdown 由主机所有者在关闭准入后调用一次。HTTP 和应用关闭同时进行，
// 共用调用方的新截止时间。HTTP 关闭不关闭升级连接；它们由 closeApp 管理。
func (h *Host) Shutdown(ctx context.Context) error {
	if ctx == nil {
		return ErrShutdownContext
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return ErrShutdownContext
	}
	appDone := make(chan error, 1)
	go func() { appDone <- h.closeApp(ctx) }()
	httpErr := h.server.Shutdown(ctx)
	if httpErr != nil {
		httpErr = errors.Join(httpErr, h.server.Close())
	}

	var serveErr error
	select {
	case <-h.done:
		serveErr = h.serveErr
	case <-ctx.Done():
		select {
		case <-h.done:
			serveErr = h.serveErr
		default:
			serveErr = ctx.Err()
		}
	}
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}

	var appErr error
	select {
	case appErr = <-appDone:
	case <-ctx.Done():
		select {
		case appErr = <-appDone:
		default:
			appErr = ctx.Err()
		}
	}
	return errors.Join(serveErr, httpErr, appErr)
}
