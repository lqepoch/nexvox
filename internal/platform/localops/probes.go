// Package localops serves local operational signals on an explicitly bound loopback listener.
// Package localops 在明确绑定的回环监听器上提供本地运行信号。
package localops

import (
	"bytes"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"

	"github.com/lqepoch/nexvox/internal/observability"
	"github.com/lqepoch/nexvox/internal/observability/logging"
	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
)

const (
	// LivePath is the exact process-liveness probe path.
	// LivePath 是进程存活探针的确切路径。
	LivePath = "/livez"
	// ReadyPath is the exact application admission-readiness probe path.
	// ReadyPath 是应用准入就绪探针的确切路径。
	ReadyPath = "/readyz"
	// MetricsPath returns bounded process-local Prometheus text.
	// MetricsPath 返回有界的进程内 Prometheus 文本。
	MetricsPath = "/metrics"

	maxMetricsBytes = 16 * 1024
	plain           = "text/plain; charset=utf-8"
)

// ErrConfig indicates missing operational dependencies or an unsafe listener.
// ErrConfig 表示缺少运行依赖，或监听器不安全。
var ErrConfig = errors.New("invalid local operations configuration")

// StateSource reports the application's actual lifecycle state without admitting work.
// StateSource 报告应用的真实生命周期状态，不接收工作。
type StateSource interface {
	State() lifecycle.State
}

type probes struct {
	address     netip.AddrPort
	state       StateSource
	metrics     *observability.Recorder
	diagnostics *logging.Pump
}

// New validates the already-open TCP listener and binds the probes to its actual endpoint.
// New 验证已打开的 TCP 监听器，并将探针绑定到其实际端点。
// The returned handler owns no listener. Mount it only on the supplied listener.
// 返回的处理器不拥有监听器，只能挂载到传入的监听器。
// Metrics are intentionally available to accepted local requests during drain; they are not a readiness signal.
// 排空期间，符合本地限制的请求仍可读取指标；指标不等于就绪信号。
func New(listener net.Listener, state StateSource, metrics *observability.Recorder) (http.Handler, error) {
	return NewWithDiagnostics(listener, state, metrics, nil)
}

// NewWithDiagnostics optionally exposes fixed counters from the same process pump.
// NewWithDiagnostics 可选地公开同一个进程日志泵的固定计数器。
func NewWithDiagnostics(listener net.Listener, state StateSource, metrics *observability.Recorder, diagnostics *logging.Pump) (http.Handler, error) {
	if listener == nil || state == nil || metrics == nil {
		return nil, ErrConfig
	}
	address, ok := literalTCP(listener.Addr())
	if !ok {
		return nil, ErrConfig
	}
	return &probes{address: address, state: state, metrics: metrics, diagnostics: diagnostics}, nil
}

func literalTCP(address any) (netip.AddrPort, bool) {
	tcp, ok := address.(*net.TCPAddr)
	if !ok || tcp == nil || tcp.Zone != "" || tcp.Port < 1 || tcp.Port > 65535 {
		return netip.AddrPort{}, false
	}
	bound := tcp.AddrPort()
	addr := bound.Addr().Unmap()
	if addr != netip.MustParseAddr("127.0.0.1") && addr != netip.IPv6Loopback() {
		return netip.AddrPort{}, false
	}
	return netip.AddrPortFrom(addr, bound.Port()), true
}

func (p *probes) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if !p.local(r) {
		write(w, r, http.StatusForbidden, plain, []byte("local requests only\n"))
		return
	}
	path := r.URL.Path
	if r.URL.Scheme != "" || r.URL.Host != "" || r.URL.Opaque != "" || r.URL.RawQuery != "" || r.URL.ForceQuery ||
		path != r.URL.EscapedPath() || (path != LivePath && path != ReadyPath && path != MetricsPath) {
		write(w, r, http.StatusNotFound, plain, []byte("not found\n"))
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		write(w, r, http.StatusMethodNotAllowed, plain, []byte("method not allowed\n"))
		return
	}
	if r.ContentLength > 0 || len(r.TransferEncoding) != 0 {
		write(w, r, http.StatusBadRequest, plain, []byte("unexpected request body\n"))
		return
	}

	switch path {
	case LivePath:
		switch p.state.State() {
		case lifecycle.NotReady, lifecycle.Ready, lifecycle.Draining:
			write(w, r, http.StatusOK, plain, []byte("alive\n"))
		default:
			write(w, r, http.StatusServiceUnavailable, plain, []byte("not live\n"))
		}
	case ReadyPath:
		if p.state.State() == lifecycle.Ready {
			write(w, r, http.StatusOK, plain, []byte("ready\n"))
		} else {
			write(w, r, http.StatusServiceUnavailable, plain, []byte("not ready\n"))
		}
	case MetricsPath:
		var buffer metricsBuffer
		err := p.metrics.Snapshot().WritePrometheus(&buffer)
		if err == nil && p.diagnostics != nil {
			err = writeDiagnostics(&buffer, p.diagnostics.Stats())
		}
		if err != nil {
			write(w, r, http.StatusServiceUnavailable, plain, []byte("metrics unavailable\n"))
			return
		}
		write(w, r, http.StatusOK, observability.ContentType, buffer.content.Bytes())
	}
}

func (p *probes) local(r *http.Request) bool {
	// Use the actual accepted socket, never forwarded or user-supplied client metadata.
	// 使用实际接收的套接字，不使用转发或用户提供的客户端元数据。
	bound, ok := literalTCP(r.Context().Value(http.LocalAddrContextKey))
	peer, err := netip.ParseAddrPort(r.RemoteAddr)
	if !ok || bound != p.address || err != nil || peer.Port() == 0 || peer.Addr() != p.address.Addr() ||
		r.Host != p.address.String() {
		return false
	}
	for header := range r.Header {
		name := strings.ToLower(header)
		if name == "forwarded" || name == "x-real-ip" || strings.HasPrefix(name, "x-forwarded-") {
			return false
		}
	}
	return true
}

type metricsBuffer struct{ content bytes.Buffer }

func (b *metricsBuffer) Write(data []byte) (int, error) {
	if len(data) > maxMetricsBytes-b.content.Len() {
		return 0, errors.New("local metrics output exceeds its bound")
	}
	return b.content.Write(data)
}

func write(w http.ResponseWriter, r *http.Request, code int, media string, body []byte) {
	w.Header().Set("Content-Type", media)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(code)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}
