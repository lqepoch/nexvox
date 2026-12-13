package awsconfig

import (
	"context"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/lqepoch/nexvox/internal/platform/preflight"
)

var ec2SessionID = regexp.MustCompile("^i-([a-f0-9]{8}|[a-f0-9]{17})$")

// VerifyGatewayWorkload performs a bounded, regional STS identity check for an approved EC2 role.
// This is runtime attestation, not a resource or permission probe.
// VerifyGatewayWorkload 对获准 EC2 角色执行有界的区域 STS 身份验证。
// 这仅验证运行时身份，不探测资源或权限。
func VerifyGatewayWorkload(ctx context.Context, approval preflight.ApprovedDynamoGatewayTarget) error {
	target, _, ok := approval.Value()
	if !ok || ctx == nil || ctx.Err() != nil {
		return ErrConfiguration
	}
	bounded, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	sdk, err := guardedStandaloneSDK(bounded, target.Region, target.Role, config.LoadDefaultConfig)
	if err != nil {
		return ErrConfiguration
	}
	name := "sts." + target.Region + ".amazonaws.com"
	client := sts.NewFromConfig(sdk, func(o *sts.Options) {
		o.Region = target.Region
		o.BaseEndpoint, o.EndpointResolver = nil, nil
		o.EndpointResolverV2 = sts.NewDefaultEndpointResolverV2()
		o.HTTPClient = guardedHTTP(func(r *http.Request) bool {
			return r.URL.Scheme == "https" && r.URL.Host == name && (r.Host == "" || r.Host == name) &&
				r.Method == http.MethodPost && r.URL.Path == "/" && r.URL.RawPath == "" && r.URL.RawQuery == "" && !r.URL.ForceQuery
		})
	})
	result, err := client.GetCallerIdentity(bounded, &sts.GetCallerIdentityInput{})
	if err != nil || bounded.Err() != nil || result == nil ||
		!matchesGatewayWorkload(target, aws.ToString(result.Account), aws.ToString(result.Arn)) {
		return ErrConfiguration
	}
	return nil
}

func matchesGatewayWorkload(target preflight.DynamoGatewayTarget, account, arn string) bool {
	if target.Partition != "aws" || account == "" || account != target.Account {
		return false
	}
	session, found := strings.CutPrefix(arn, "arn:aws:sts::"+target.Account+":assumed-role/"+target.Role+"/")
	return found && ec2SessionID.MatchString(session)
}
