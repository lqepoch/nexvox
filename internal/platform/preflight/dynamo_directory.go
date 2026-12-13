package preflight

import (
	"net/url"
	"slices"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// DynamoDirectoryTarget selects the same-region Cognito issuer and directory table for this workload.
// DynamoDirectoryTarget 为此工作负载选择同区域的 Cognito 签发方和目录表。
type DynamoDirectoryTarget struct {
	Dynamo         DynamoTarget
	Issuer         string
	Tenant         channel.TenantID
	DirectoryTable string
	Timeout        time.Duration
}

// ApprovedDynamoDirectoryTarget seals the workload and issuer together after one independent approval.
// ApprovedDynamoDirectoryTarget 在一次独立审批后封装工作负载和签发方。
type ApprovedDynamoDirectoryTarget struct {
	target  DynamoDirectoryTarget
	binding IssuerBinding
}

// Value returns independent copies of the approved target and verifier policy.
// Value 返回批准目标和验证策略的独立副本。
func (a ApprovedDynamoDirectoryTarget) Value() (DynamoDirectoryTarget, IssuerBinding, bool) {
	b := a.binding
	b.Cognito.RequiredScopes = slices.Clone(b.Cognito.RequiredScopes)
	return a.target, b, a.target.Dynamo.Account != ""
}

// ApproveDynamoDirectoryTarget does not mint workload identity or verify AWS resources.
// ApproveDynamoDirectoryTarget 不签发工作负载身份，也不验证 AWS 资源。
func ApproveDynamoDirectoryTarget(c Config, a Approval, proposed, approved DynamoDirectoryTarget) (ApprovedDynamoDirectoryTarget, error) {
	if _, err := ApproveDynamoTarget(c, a, proposed.Dynamo, approved.Dynamo); err != nil {
		return ApprovedDynamoDirectoryTarget{}, err
	}
	if proposed != approved || !dynamoTable.MatchString(proposed.DirectoryTable) ||
		proposed.DirectoryTable == proposed.Dynamo.AuthorityTable || proposed.DirectoryTable == proposed.Dynamo.MessageTable ||
		proposed.Timeout <= 0 || proposed.Timeout > c.Timeouts.Authority || proposed.Timeout > 3*time.Second {
		return ApprovedDynamoDirectoryTarget{}, ErrDynamoTarget
	}
	binding, err := projectRegionalDynamoIssuer(c, a, proposed.Issuer, proposed.Dynamo.Region, proposed.Tenant)
	if err != nil {
		return ApprovedDynamoDirectoryTarget{}, err
	}
	return ApprovedDynamoDirectoryTarget{target: proposed, binding: binding}, nil
}

func projectRegionalDynamoIssuer(c Config, a Approval, issuerURL, region string, tenant channel.TenantID) (IssuerBinding, error) {
	binding, err := projectValidatedIssuerBinding(c, a, issuerURL)
	if err != nil {
		return IssuerBinding{}, err
	}
	if binding.Tenant != tenant {
		return IssuerBinding{}, ErrIssuers
	}
	// The projection already validates canonical Cognito URL and pool Region. Narrow its host to the workload Region.
	// 投影已验证规范 Cognito URL 和用户池区域；这里将主机限定于工作负载区域。
	issuer, err := url.Parse(binding.Cognito.Issuer)
	host := "cognito-idp." + region + ".amazonaws.com"
	if err != nil || (issuer.Host != host && issuer.Host != "issuer-"+host) {
		return IssuerBinding{}, ErrIssuers
	}
	return binding, nil
}
