package centrifuge

import (
	"slices"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

// WithValkey returns opt-in broker wiring for use in Config.AttachBroker.
// WithValkey 返回可显式传给 Config.AttachBroker 的 Valkey 中间件绑定。
// It retains the normal policy-gated transport and does not create a listener.
// 它保留原有的策略控制传输，并且不会创建监听服务。
func WithValkey(cfg valkey.Config) BrokerAttachment {
	cfg.Endpoints = slices.Clone(cfg.Endpoints)
	if cfg.TLS != nil {
		cfg.TLS = cfg.TLS.Clone()
	}
	return func(node *upstream.Node) (func(), error) {
		return valkey.Attach(node, cfg)
	}
}
