//go:build !linux

package preflight

import "context"

func systemDeploymentReader(context.Context, string, int, bool) (deploymentFile, error) {
	return deploymentFile{}, ErrDeploymentVerification
}

func systemGatewayKeyReader(context.Context, string, int) (deploymentFile, error) {
	return deploymentFile{}, ErrDeploymentVerification
}
