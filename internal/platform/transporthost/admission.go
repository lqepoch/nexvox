package transporthost

import (
	"context"
	"errors"
	"net/http"

	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
)

// IngressAdmission owns listener readiness and short command leases, not route policy.
// IngressAdmission 管理监听器就绪和短命令租约，不负责路由策略。
type IngressAdmission struct {
	owner context.Context
	phase *lifecycle.Lifecycle
	deny  func(http.ResponseWriter)
}

// NewIngressAdmission pairs one lifecycle and owner with the profile's existing rejection response.
// NewIngressAdmission 将一个生命周期及所有者与当前配置原有的拒绝响应绑定。
func NewIngressAdmission(owner context.Context, phase *lifecycle.Lifecycle, deny func(http.ResponseWriter)) (*IngressAdmission, error) {
	if owner == nil || phase == nil || deny == nil {
		return nil, errors.New("transport host: incomplete ingress admission")
	}
	return &IngressAdmission{owner: owner, phase: phase, deny: deny}, nil
}

// Acquire reserves a synchronous unit of work only while the current owner can serve.
// Acquire 仅在当前所有者能提供服务时预留一个同步工作单元。
func (a *IngressAdmission) Acquire() (func(), bool) {
	if a.owner.Err() != nil {
		return nil, false
	}
	done, ok := a.phase.Admit()
	if !ok {
		return nil, false
	}
	if a.owner.Err() != nil {
		done()
		return nil, false
	}
	return done, true
}

// Command holds the command lease without changing the admitted request context.
// Command 持有命令租约，不改变已准入请求的上下文。
func (a *IngressAdmission) Command(next http.Handler) http.Handler {
	return a.command(next, false)
}

// AuthorityCommand additionally ends the admitted request context when its authority closes.
// AuthorityCommand 还会在权威关闭时结束已准入请求的上下文。
func (a *IngressAdmission) AuthorityCommand(next http.Handler) http.Handler {
	return a.command(next, true)
}

func (a *IngressAdmission) command(next http.Handler, cancelWithOwner bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		done, ok := a.Acquire()
		if !ok {
			a.deny(w)
			return
		}
		defer done()
		if cancelWithOwner {
			call, cancel := context.WithCancel(request.Context())
			defer cancel()
			stop := context.AfterFunc(a.owner, cancel)
			defer stop()
			if a.owner.Err() != nil {
				cancel()
			}
			request = request.WithContext(call)
		}
		next.ServeHTTP(w, request)
	})
}

// Upgrade checks readiness without holding a command lease for the socket lifetime.
// Upgrade 检查就绪状态，不在连接整个生命周期内占用命令租约。
func (a *IngressAdmission) Upgrade(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if a.phase.State() != lifecycle.Ready || a.owner.Err() != nil {
			a.deny(w)
			return
		}
		next.ServeHTTP(w, request)
	})
}
