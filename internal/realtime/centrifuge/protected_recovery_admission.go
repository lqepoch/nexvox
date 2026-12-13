package centrifuge

import (
	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
)

// Reject actual resume intent before it reaches the native broker read.
// SubscribeEvent.Recoverable is a capability flag, not the requested resume.
// 在实际恢复意图进入原生中间件读取前拒绝它。
// SubscribeEvent.Recoverable 是能力标记，不代表本次恢复请求。
func rejectUnapprovedProtectedRecovery(cmd *protocol.Command) error {
	if cmd == nil {
		return upstream.ErrorPermissionDenied
	}
	if req := cmd.Subscribe; req != nil && (req.Recover || req.Epoch != "" || req.Offset != 0) {
		return upstream.ErrorPermissionDenied
	}
	// Protected connections do not grant server subscriptions at Connect.
	// 受保护连接在 Connect 时不授予服务端订阅。
	if req := cmd.Connect; req != nil && len(req.Subs) != 0 {
		return upstream.ErrorPermissionDenied
	}
	return nil
}
