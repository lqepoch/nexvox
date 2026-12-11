package standalone

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
)

const (
	// WebSocketPath is the local realtime transport endpoint.
	// WebSocketPath 是本地实时传输端点。
	WebSocketPath = "/connection/websocket"
	// HealthPath reports that the local host is running, not external dependencies.
	// HealthPath 仅报告本地主机运行状态，不代表外部依赖可用。
	HealthPath = "/healthz"
)

// Server is a loopback-only realtime host; cancellation starts bounded shutdown.
// Server 是仅限回环的实时主机；取消上下文后开始限时关闭。
type Server struct {
	addr     netip.AddrPort
	realtime *centrifuge.Adapter
	done     chan struct{}
	failure  error
}

// Start binds a literal loopback listener and starts the policy-gated transport.
// Start 绑定字面量回环监听地址并启动受策略控制的实时传输。
func Start(ctx context.Context, config Config, policy centrifuge.Config) (*Server, error) {
	endpoint, err := config.Validate()
	if err != nil {
		return nil, err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", endpoint.String())
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, listener.Close())
	}
	realtime, err := centrifuge.New(policy)
	if err != nil {
		return nil, errors.Join(err, listener.Close())
	}
	// Construction may finish after the owner canceled. Do not hand off the
	// listener or advertise a successful start; roll back with a fresh budget.
	// 构造可能在所有者取消后才结束；不交接监听器或报告启动成功，并用独立时限回滚。
	if err := ctx.Err(); err != nil {
		listenerErr := listener.Close()
		drain, cancel := context.WithTimeout(context.WithoutCancel(ctx), config.DrainTimeout)
		defer cancel()
		return nil, errors.Join(err, listenerErr, realtime.Shutdown(drain))
	}
	s := &Server{addr: listener.Addr().(*net.TCPAddr).AddrPort(), realtime: realtime, done: make(chan struct{})}
	mux := http.NewServeMux()
	mux.Handle("GET "+WebSocketPath, realtime)
	mux.HandleFunc("GET "+HealthPath, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	httpServer := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 3 * time.Second,
		IdleTimeout:       15 * time.Second,
		MaxHeaderBytes:    16 * 1024,
	}
	go s.run(ctx, httpServer, listener, config.DrainTimeout)
	return s, nil
}

// Addr returns the actual bound address, including an OS-assigned port when used.
// Addr 返回实际监听地址，包括操作系统分配的端口（如使用）。
func (s *Server) Addr() netip.AddrPort { return s.addr }

// Publish is a trusted in-process path, never an HTTP client endpoint.
// Publish 是可信进程内调用路径，不对 HTTP 客户端开放。
func (s *Server) Publish(ctx context.Context, key channel.WorldChannelKey, payload []byte) error {
	return s.realtime.Publish(ctx, key, payload)
}

// Wait blocks until cleanup is finished and is safe for multiple callers.
// Wait 等待资源清理完毕，支持多个调用方同时等待。
func (s *Server) Wait() error {
	<-s.done
	return s.failure
}

func (s *Server) run(ctx context.Context, server *http.Server, listener net.Listener, budget time.Duration) {
	defer close(s.done)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	var serveErr error
	var exited bool
	select {
	case <-ctx.Done():
	case serveErr = <-served:
		exited = true
	}
	// Drain HTTP and WebSocket in parallel under one shared time budget.
	// HTTP 与 WebSocket 并行退出，共用一个时限。
	drain, cancel := context.WithTimeout(context.WithoutCancel(ctx), budget)
	defer cancel()
	realtimeStopped := make(chan error, 1)
	go func() { realtimeStopped <- s.realtime.Shutdown(drain) }()
	httpErr := server.Shutdown(drain)
	if httpErr != nil {
		httpErr = errors.Join(httpErr, server.Close())
	}
	if !exited {
		serveErr = <-served
	}
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	var realtimeErr error
	select {
	case realtimeErr = <-realtimeStopped:
	case <-drain.Done():
		realtimeErr = drain.Err()
	}
	s.failure = errors.Join(serveErr, httpErr, realtimeErr)
}
