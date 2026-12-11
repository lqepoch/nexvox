// Package reportpolicy defines dormant policy vocabulary mappings for reports.
// reportpolicy 包定义未挂载的举报策略术语映射。
package reportpolicy

import (
	"github.com/lqepoch/nexvox/internal/service/authorization"
	"github.com/lqepoch/nexvox/internal/service/report"
)

// ChannelAction maps only the explicit report Submit action. An unrecognized
// action grants nothing. Mapping or a successful gate check is not evidence
// visibility, verified session issuance, or the owning atomic report transaction.
// ChannelAction 只映射明确的举报 Submit 操作，未知操作不授予权限。
// 映射或通过关口不代表证据可见、已核验的会话签发或同一原子举报事务。
func ChannelAction(action report.Action) (authorization.Action, bool) {
	if action != report.Submit {
		return 0, false
	}
	return authorization.Report, true
}
