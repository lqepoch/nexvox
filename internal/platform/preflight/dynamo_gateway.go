package preflight

import (
	"slices"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// DynamoGatewayTarget specifies the standalone workload and two gateway tables, never message or stream resources.
// DynamoGatewayTarget 指定独立工作负载及两张网关表，不包含消息或流资源。
type DynamoGatewayTarget struct {
	Partition, Region, Account, Role string
	AuthorityTable, DirectoryTable   string
	Issuer                           string
	Tenant                           channel.TenantID
	Timeout                          time.Duration
}

// ApprovedDynamoGatewayTarget binds independent approval to the exact gateway target and issuer.
// ApprovedDynamoGatewayTarget 将独立批准绑定到确切的网关目标与签发方。
type ApprovedDynamoGatewayTarget struct {
	target  DynamoGatewayTarget
	binding IssuerBinding
}

// Value returns detached approved values; the zero representation is not approved.
// Value 返回独立的批准值；零值不代表批准。
func (g ApprovedDynamoGatewayTarget) Value() (DynamoGatewayTarget, IssuerBinding, bool) {
	b := g.binding
	b.Cognito.RequiredScopes = slices.Clone(b.Cognito.RequiredScopes)
	return g.target, b, g.target.Account != ""
}

// ApproveDynamoGatewayTarget compares independently approved input without contacting AWS.
// ApproveDynamoGatewayTarget 比较独立获准的输入，不访问 AWS。
func ApproveDynamoGatewayTarget(c Config, a Approval, proposed, approved DynamoGatewayTarget) (ApprovedDynamoGatewayTarget, error) {
	if err := Validate(c, a); err != nil {
		return ApprovedDynamoGatewayTarget{}, err
	}
	if proposed != approved || !validDynamoWorkload(c, proposed.Partition, proposed.Region, proposed.Account, proposed.Role) ||
		!dynamoTable.MatchString(proposed.AuthorityTable) || !dynamoTable.MatchString(proposed.DirectoryTable) ||
		proposed.AuthorityTable == proposed.DirectoryTable || proposed.Timeout <= 0 ||
		proposed.Timeout > c.Timeouts.Authority || proposed.Timeout > 3*time.Second {
		return ApprovedDynamoGatewayTarget{}, ErrDynamoTarget
	}
	b, err := projectRegionalDynamoIssuer(c, a, proposed.Issuer, proposed.Region, proposed.Tenant)
	if err != nil {
		return ApprovedDynamoGatewayTarget{}, err
	}
	return ApprovedDynamoGatewayTarget{target: proposed, binding: b}, nil
}
