package preflight

import "slices"

// ProjectIssuerBinding returns the local tenant and verifier policy for one
// exact issuer that was both selected and independently approved. The issuer
// input may narrow a validated deployment but is not an authenticated token
// claim or evidence of trusted configuration provenance. No alias fallback,
// verifier startup, refresh, binding lookup, or provider calls occur here.
// ProjectIssuerBinding 返回一个同时被选中且独立获批的确切签发方的本地租户和验证策略。
// 签发方输入只能缩小已校验部署的范围，不代表已认证的令牌声明或可信配置来源证据。
// 不执行别名回退、验证器启动、刷新、关联查询或厂商调用。
//
// A downstream composition may copy Tenant and Cognito to the application
// authenticator separately from its trusted resolver and refresh budgets.
// 下游组装可将 Tenant 和 Cognito 传给应用认证器，另行配置可信解析器和刷新时限。
func ProjectIssuerBinding(candidate Config, approval Approval, issuer string) (IssuerBinding, error) {
	if err := Validate(candidate, approval); err != nil {
		return IssuerBinding{}, err
	}
	return projectValidatedIssuerBinding(candidate, approval, issuer)
}

// The caller must already have validated both sides of the same deployment.
// 调用方必须已验证同一部署的候选和批准配置。
func projectValidatedIssuerBinding(candidate Config, approval Approval, issuer string) (IssuerBinding, error) {
	for _, selected := range candidate.Issuers {
		if selected.Cognito.Issuer != issuer {
			continue
		}
		// Copy the approved policy, not a mutable candidate or approval slice.
		// 复制批准的策略，不共享候选或批准配置中的可变切片。
		for _, approved := range approval.Issuers {
			if approved.Cognito.Issuer == issuer {
				approved.Cognito.RequiredScopes = slices.Clone(approved.Cognito.RequiredScopes)
				return approved, nil
			}
		}
		break
	}
	return IssuerBinding{}, ErrIssuers
}
